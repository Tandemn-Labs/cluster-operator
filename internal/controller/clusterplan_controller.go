/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	dynamov1beta1 "github.com/ai-dynamo/dynamo/deploy/operator/api/v1beta1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	plannerv1alpha1 "github.com/Tandemn-Labs/cluster-operator/api/v1alpha1"
	"github.com/Tandemn-Labs/cluster-operator/internal/inference"
)

// ClusterPlanReconciler reconciles a ClusterPlan object
type ClusterPlanReconciler struct {
	client.Client
	APIReader         client.Reader
	Scheme            *runtime.Scheme
	WorkloadNamespace string
}

// +kubebuilder:rbac:groups=planner.tandemn.com,resources=clusterplans,verbs=get;list;watch
// +kubebuilder:rbac:groups=planner.tandemn.com,resources=clusterplans/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=planner.tandemn.com,resources=clusterplans/finalizers,verbs=update
// +kubebuilder:rbac:groups=planner.tandemn.com,resources=inferenceprofiles,verbs=get;list;watch
// +kubebuilder:rbac:groups=nvidia.com,resources=dynamographdeployments,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list

// Reconcile converges desired ranks and deletes removed ranks independently.
func (r *ClusterPlanReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {

	// Get the plan from the ctrl.Request
	plan := &plannerv1alpha1.ClusterPlan{}
	if err := r.Get(ctx, req.NamespacedName, plan); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !plan.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	// Gather existing collection of RankStatus
	status := plan.Status.DeepCopy()
	previous := make(map[rankKey]plannerv1alpha1.RankStatus, len(plan.Status.Ranks))
	for _, state := range status.Ranks {
		previous[rankKey{state.JobID, state.RankID}] = state
	}

	// desired = boolean map of which ranks are in current ClusterPlan spec
	// status.Ranks = All RankStatus of ranks in spec (if old, copy state; if new, make new RankStatus)
	// + All RankStatus of ranks in status but NOT in spec (To be pruned)
	desired := make(map[rankKey]bool, len(plan.Spec.Ranks))
	status.Ranks = make([]plannerv1alpha1.RankStatus, 0, len(plan.Spec.Ranks)+len(previous))
	for _, spec := range plan.Spec.Ranks {
		key := rankKey{spec.JobID, spec.RankID}
		desired[key] = true
		state, exists := previous[key]
		if !exists {
			state = plannerv1alpha1.RankStatus{JobID: spec.JobID, RankID: spec.RankID}
		}
		status.Ranks = append(status.Ranks, state)
	}
	for _, old := range plan.Status.Ranks {
		if !desired[rankKey{old.JobID, old.RankID}] {
			status.Ranks = append(status.Ranks, previous[rankKey{old.JobID, old.RankID}])
		}
	}

	// Main loop to take action for each rank in the spec
	// pending is a OR gate, At least one rank pending means ClusterPlan pending; All ranks ready means ClusterPlan ready
	pending := false
	var retryErrors []error
	for i, rankSpec := range plan.Spec.Ranks {
		rankStatus := &status.Ranks[i]
		// If this rank already exists, check if execution hash changed.
		if rankStatus.Resolution != nil && rankStatus.Resolution.ExecutionHash != inference.ExecutionHash(rankSpec) {
			setRankNotApplied(rankStatus, plan.Generation, "ExecutionChanged", "execution configuration changed; use a new rank-id")
			continue
		}
		adapter, err := inference.ForRank(rankSpec)
		if err != nil {
			setRankNotApplied(rankStatus, plan.Generation, "UnsupportedExecutor", err.Error())
			continue
		}

		// Main reconciliation function called for this rank
		// rankStatus is previous state (if exists), else an empty RankStatus with jobid + rank-id
		waiting, err := r.reconcileRank(ctx, plan, rankSpec, adapter, rankStatus)
		pending = pending || waiting
		if _, checkpointFailed := errors.AsType[*checkpointError](err); checkpointFailed {
			return ctrl.Result{}, errors.Join(append(retryErrors, err)...)
		}
		// Filters out configErr so that they don't add to the retryErrors array
		if _, configErr := errors.AsType[*configurationError](err); err != nil && !configErr {
			retryErrors = append(retryErrors, fmt.Errorf("rank %s/%s: %w", rankSpec.JobID, rankSpec.RankID, err))
		}
	}

	retained := status.Ranks[:len(plan.Spec.Ranks)]
	// Loop through entries BEYOND the ranks in current spec
	// These are the removed ranks that are present in ClusterPlanStatus.RankStatus but no longer in current spec
	for i := len(plan.Spec.Ranks); i < len(status.Ranks); i++ {
		state := &status.Ranks[i]
		waiting, err := r.deleteRank(ctx, plan, state)
		if err != nil {
			setRankNotApplied(state, plan.Generation, "DeleteFailed", err.Error())
			retryErrors = append(retryErrors, fmt.Errorf("deleting rank %s/%s: %w", state.JobID, state.RankID, err))
		} else if waiting {
			setRankNotApplied(state, plan.Generation, "Deleting", "Waiting for removed rank resources to be deleted")
		}
		if waiting || err != nil {
			retained = append(retained, *state)
			pending = true
		}
	}
	status.Ranks = retained
	if len(status.Ranks) == 0 {
		status.Ranks = nil
	}

	status.ObservedGeneration = plan.Generation
	summarizeRanks(status, desired, plan.Generation)
	if err := r.updateStatus(ctx, plan, *status); err != nil {
		retryErrors = append(retryErrors, err)
	}
	if err := errors.Join(retryErrors...); err != nil {
		return ctrl.Result{}, err
	}
	if pending {
		return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
	}
	return ctrl.Result{}, nil
}

type rankKey struct{ job, rank string }

type resourceKey struct {
	gvk schema.GroupVersionKind
	key client.ObjectKey
}

// A failed checkpoint prevents dependent writes and aborts this pass.
type checkpointError struct{ error }

func (e *checkpointError) Unwrap() error { return e.error }

// Return type:
// false, err - Possible errors: ProfileResolutionFailed, BuildFailed, CheckpointFailed, ReconcileFailed
// true, nil - Resource is terminating OR not ready
func (r *ClusterPlanReconciler) reconcileRank(
	ctx context.Context, plan *plannerv1alpha1.ClusterPlan, rankSpec plannerv1alpha1.RankSpec,
	adapter inference.Adapter, rankStatus *plannerv1alpha1.RankStatus,
) (bool, error) {

	// Fill up rank placement if rank does not have stored RankStatus (likely new)
	resolution := rankStatus.Resolution
	if resolution == nil {
		profile, err := r.resolveProfile(ctx, rankSpec.Executors, adapter.DefaultProfileName())
		if err != nil {
			setRankNotApplied(rankStatus, plan.Generation, "ProfileResolutionFailed", err.Error())
			return false, err
		}
		resolution = &plannerv1alpha1.RankResolution{
			ExecutionHash: inference.ExecutionHash(rankSpec),
			ProfileName:   profile.Name, ProfileGeneration: profile.Generation,
			Profile:      *profile.Spec.DeepCopy(),
			WorkloadType: rankSpec.Type,
		}
		resolution.PodRequirements, err = adapter.PodRequirements(rankSpec)
		if err != nil {
			setRankNotApplied(rankStatus, plan.Generation, "BuildFailed", err.Error())
			return false, &configurationError{err}
		}
	}

	// Re-build all downstream resources in memory
	newResources, err := adapter.Build(plan, rankSpec, &resolution.Profile)
	if err != nil {
		setRankNotApplied(rankStatus, plan.Generation, "BuildFailed", err.Error())
		return false, &configurationError{err}
	}

	// Basic checks, populate some data in the objects generated
	references, err := r.prepareResources(plan, rankSpec, rankStatus, newResources)
	if err != nil {
		setRankNotApplied(rankStatus, plan.Generation, "BuildFailed", err.Error())
		return false, &configurationError{err}
	}

	// For new ranks, populate the new RankStatus and checkpoint
	if rankStatus.Resolution == nil {
		rankStatus.Resolution, rankStatus.Resources = resolution, references
		setRankNotApplied(rankStatus, plan.Generation, "Applying", "Execution resolution and resource inventory prepared")
		// Persist the complete inventory before any creation, including across a crash between writes.
		if err := r.checkpointRank(ctx, plan, rankStatus); err != nil {
			return false, &checkpointError{err}
		}
	}

	observed := make([]inference.Resource, 0, len(newResources))
	for _, newResource := range newResources {
		live, err := r.applyResource(ctx, plan, rankSpec, adapter, newResource.Object)
		if err != nil {
			err = fmt.Errorf("resource %s (%s %s): %w", newResource.Key,
				newResource.Object.GetObjectKind().GroupVersionKind().Kind, client.ObjectKeyFromObject(newResource.Object), err)
			setRankNotApplied(rankStatus, plan.Generation, "ApplyFailed", err.Error())
			return false, err
		}
		if !live.GetDeletionTimestamp().IsZero() {
			setRankNotApplied(rankStatus, plan.Generation, "ResourceTerminating",
				fmt.Sprintf("Resource %s is still terminating", newResource.Key))
			return true, nil
		}
		observed = append(observed, inference.Resource{Key: newResource.Key, Object: live})
	}
	meta.SetStatusCondition(&rankStatus.Conditions, metav1.Condition{
		Type: plannerv1alpha1.ConditionApplied, Status: metav1.ConditionTrue, ObservedGeneration: plan.Generation,
		Reason: "Reconciled", Message: "All rank resources have been applied",
	})

	// Invoke adapter to check readiness
	readiness := adapter.Readiness(observed)
	meta.SetStatusCondition(&rankStatus.Conditions, metav1.Condition{
		Type: plannerv1alpha1.ConditionReady, Status: readiness.Status, ObservedGeneration: plan.Generation,
		Reason: readiness.Reason, Message: readiness.Message,
	})
	return readiness.Status != metav1.ConditionTrue, nil
}

// Returns list of RankResourceReferences
// Edits the passed in newResources and modifies the object name, namespace, GVK, labels, annotations, owner
// For new ranks, initialize the resource ref. For old ranks,
func (r *ClusterPlanReconciler) prepareResources(
	plan *plannerv1alpha1.ClusterPlan, spec plannerv1alpha1.RankSpec,
	rankStatus *plannerv1alpha1.RankStatus, newResources []inference.Resource,
) ([]plannerv1alpha1.RankResourceReference, error) {
	if len(newResources) == 0 {
		return nil, fmt.Errorf("adapter returned no resources")
	}

	// Rank exists
	if rankStatus.Resolution != nil && len(newResources) != len(rankStatus.Resources) {
		return nil, fmt.Errorf("resource inventory changed; use a new rank-id")
	}

	// Build map indexing existing resources by key
	prevResourceRefs := make(map[string]plannerv1alpha1.RankResourceReference, len(rankStatus.Resources))
	for _, reference := range rankStatus.Resources {
		prevResourceRefs[reference.Key] = reference
	}

	// Loop through each resource in list
	keys := make(map[string]bool, len(newResources))
	objects := make(map[resourceKey]bool, len(newResources))
	references := make([]plannerv1alpha1.RankResourceReference, 0, len(newResources))
	for _, newResource := range newResources {
		if newResource.Key == "" || keys[newResource.Key] || newResource.Object == nil {
			return nil, fmt.Errorf("adapter returned an empty/duplicate resource key or missing object: %q", newResource.Key)
		}
		keys[newResource.Key] = true
		newObject := newResource.Object
		gvk, err := apiutil.GVKForObject(newObject, r.Scheme)
		if err != nil {
			return nil, err
		}
		newResourceRef := plannerv1alpha1.RankResourceReference{
			Key: newResource.Key, APIVersion: gvk.GroupVersion().String(), Kind: gvk.Kind,
			Namespace: r.WorkloadNamespace, Name: newObject.GetName(),
		}

		// Rank exists, basic check that key of resource + API version + kind is the same
		if rankStatus.Resolution != nil {
			prevResourceRef, exists := prevResourceRefs[newResource.Key]
			if !exists || prevResourceRef.APIVersion != newResourceRef.APIVersion || prevResourceRef.Kind != newResourceRef.Kind {
				return nil, fmt.Errorf("resource %q identity changed; use a new rank-id", newResource.Key)
			}
			newResourceRef = prevResourceRef
		}

		// Maintain stable names and namespaces
		// Case 1: New rank, setting name and namespace doesn't do anything
		// Case 2: Old rank, setting name and namespace to follow what its already called previously
		newObject.SetName(newResourceRef.Name)
		newObject.SetNamespace(newResourceRef.Namespace)
		newObject.GetObjectKind().SetGroupVersionKind(gvk)
		key := resourceKey{gvk: gvk, key: client.ObjectKeyFromObject(newObject)}
		if newResourceRef.Name == "" || objects[key] {
			return nil, fmt.Errorf("adapter returned an empty/duplicate resource identity: %s %s", gvk, key.key)
		}
		objects[key] = true

		// Set plan UID, job-id, rank-id and owner references
		labels := newObject.GetLabels()
		if labels == nil {
			labels = map[string]string{}
		}
		labels[inference.PlanUIDLabel] = string(plan.UID)
		newObject.SetLabels(labels)
		annotations := newObject.GetAnnotations()
		if annotations == nil {
			annotations = map[string]string{}
		}
		annotations[inference.JobIDAnnotation], annotations[inference.RankAnnotation] = spec.JobID, spec.RankID
		newObject.SetAnnotations(annotations)
		if err := controllerutil.SetControllerReference(plan, newObject, r.Scheme); err != nil {
			return nil, err
		}
		references = append(references, newResourceRef)
	}
	return references, nil
}

// Modify the ClusterPlanStatus.RankStatus for the specified rank, and update the whole ClusterPlanStatus
func (r *ClusterPlanReconciler) checkpointRank(
	ctx context.Context, plan *plannerv1alpha1.ClusterPlan, state *plannerv1alpha1.RankStatus,
) error {
	status := plan.Status.DeepCopy()
	index := slices.IndexFunc(status.Ranks, func(previous plannerv1alpha1.RankStatus) bool {
		return previous.JobID == state.JobID && previous.RankID == state.RankID
	})
	if index < 0 {
		status.Ranks = append(status.Ranks, *state)
	} else {
		status.Ranks[index] = *state
	}
	return r.updateStatus(ctx, plan, *status)
}

// Actual function that creates the resource if it doesn't already exist
// Otherwise invoke adapter to decide if there are further reconciliation steps
// (e.g. execution drift, scale/replica change)
func (r *ClusterPlanReconciler) applyResource(
	ctx context.Context, plan *plannerv1alpha1.ClusterPlan, rankSpec plannerv1alpha1.RankSpec,
	adapter inference.Adapter, desired client.Object,
) (client.Object, error) {
	// Grab the existing reconciled resource from cache
	existing := desired.DeepCopyObject().(client.Object)
	key := client.ObjectKeyFromObject(existing)
	if err := r.Get(ctx, key, existing); err != nil {
		if !apierrors.IsNotFound(err) {
			return nil, err
		}
		// Create fails on a name collision; it cannot adopt a concurrently created object.
		if err := r.Create(ctx, desired); err != nil {
			return nil, err
		}
		// Success case for new rank, create succeeded
		return desired, nil
	}

	// Resource found but ownership wrong
	if !metav1.IsControlledBy(existing, plan) {
		return nil, fmt.Errorf("resource %s is not controlled by this ClusterPlan", key)
	}
	// Resource being terminated
	if !existing.GetDeletionTimestamp().IsZero() {
		return existing, nil
	}

	before := existing.DeepCopyObject().(client.Object)
	// Invoke adapter
	changed, err := adapter.ReconcileResource(existing, desired, rankSpec)
	if err != nil {
		return nil, fmt.Errorf("repairing execution/scaling configuration: %w", err)
	}
	labels, annotations := maps.Clone(existing.GetLabels()), maps.Clone(existing.GetAnnotations())
	if labels == nil {
		labels = map[string]string{}
	}
	if annotations == nil {
		annotations = map[string]string{}
	}
	maps.Copy(labels, desired.GetLabels())
	maps.Copy(annotations, desired.GetAnnotations())
	existing.SetLabels(labels)
	existing.SetAnnotations(annotations)
	if changed || !maps.Equal(before.GetLabels(), labels) || !maps.Equal(before.GetAnnotations(), annotations) {
		if err := r.Patch(ctx, existing, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})); err != nil {
			return nil, fmt.Errorf("applying execution/scaling configuration: %w", err)
		}
	}
	return existing, nil
}

func (r *ClusterPlanReconciler) deleteRank(
	ctx context.Context, plan *plannerv1alpha1.ClusterPlan, state *plannerv1alpha1.RankStatus,
) (bool, error) {
	pending := false
	var failures []error
	for _, reference := range state.Resources {
		object, err := r.Scheme.New(schema.FromAPIVersionAndKind(reference.APIVersion, reference.Kind))
		if err != nil {
			failures = append(failures, err)
			continue
		}
		resource := object.(client.Object)
		key := client.ObjectKey{Namespace: reference.Namespace, Name: reference.Name}
		if err := r.Get(ctx, key, resource); err != nil {
			if !apierrors.IsNotFound(err) {
				failures = append(failures, fmt.Errorf("reading %s %s: %w", reference.Kind, key, err))
			}
			continue
		}
		if !metav1.IsControlledBy(resource, plan) {
			failures = append(failures, fmt.Errorf("%s %s is not controlled by this ClusterPlan", reference.Kind, key))
			continue
		}
		pending = true
		if !resource.GetDeletionTimestamp().IsZero() {
			continue
		}
		uid := resource.GetUID()
		if err := r.Delete(ctx, resource, client.Preconditions{UID: &uid}); client.IgnoreNotFound(err) != nil {
			failures = append(failures, fmt.Errorf("deleting %s %s: %w", reference.Kind, key, err))
		}
	}
	// A deleted DGD can leave descendant Pods draining after the direct inventory is gone.
	var pods corev1.PodList
	if err := r.APIReader.List(ctx, &pods, client.MatchingLabels{inference.PlanUIDLabel: string(plan.UID)}); err != nil {
		failures = append(failures, fmt.Errorf("reading draining pods: %w", err))
	} else {
		for i := range pods.Items {
			pod := &pods.Items[i]
			if !inference.PodIsTerminal(pod) &&
				inference.PodBelongsToRank(pod, string(plan.UID), state.JobID, state.RankID) {
				pending = true
			}
		}
	}
	return pending, errors.Join(failures...)
}

// Sets Applied and Ready conditions for a given RankStatus to False
func setRankNotApplied(state *plannerv1alpha1.RankStatus, generation int64, reason, message string) {
	for _, conditionType := range []string{plannerv1alpha1.ConditionApplied, plannerv1alpha1.ConditionReady} {
		meta.SetStatusCondition(&state.Conditions, metav1.Condition{
			Type: conditionType, Status: metav1.ConditionFalse, ObservedGeneration: generation,
			Reason: reason, Message: message,
		})
	}
}

// Set overall conditions for ClusterPlanStatus, by checking the corresponding condition in all the contained ranks
func summarizeRanks(status *plannerv1alpha1.ClusterPlanStatus, desired map[rankKey]bool, generation int64) {
	for _, conditionType := range []string{plannerv1alpha1.ConditionApplied, plannerv1alpha1.ConditionReady} {
		condition := metav1.Condition{
			Type: conditionType, Status: metav1.ConditionTrue, ObservedGeneration: generation,
			Reason: "Reconciled", Message: "All desired resources have been applied and removed resources are being deleted",
		}
		if conditionType == plannerv1alpha1.ConditionReady {
			condition.Reason, condition.Message = plannerv1alpha1.ConditionReady, "All ranks are ready and cleanup is complete"
		}
		failures := 0
		firstFailure := ""
		for _, rankStatus := range status.Ranks {
			rankCondition := meta.FindStatusCondition(rankStatus.Conditions, conditionType)
			if !desired[rankKey{rankStatus.JobID, rankStatus.RankID}] &&
				conditionType == plannerv1alpha1.ConditionApplied && rankCondition.Reason == "Deleting" {
				continue
			}
			if rankCondition.Status != metav1.ConditionTrue {
				failures++
				if firstFailure == "" {
					firstFailure = fmt.Sprintf("rank %s/%s: %s", rankStatus.JobID, rankStatus.RankID, rankCondition.Message)
				}
			}
		}
		if failures > 0 {
			condition.Status = metav1.ConditionFalse
			condition.Reason = "RanksNot" + conditionType
			condition.Message = fmt.Sprintf("%d rank(s) require attention; %s", failures, firstFailure)
		}
		meta.SetStatusCondition(&status.Conditions, condition)
	}
}

func (r *ClusterPlanReconciler) updateStatus(
	ctx context.Context, plan *plannerv1alpha1.ClusterPlan, status plannerv1alpha1.ClusterPlanStatus,
) error {
	if equality.Semantic.DeepEqual(plan.Status, status) {
		return nil
	}
	updated := plan.DeepCopy()
	updated.Status = *status.DeepCopy()
	if err := r.Status().Patch(ctx, updated, client.MergeFromWithOptions(plan, client.MergeFromWithOptimisticLock{})); err != nil {
		return err
	}
	*plan = *updated
	return nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *ClusterPlanReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if problems := validation.IsDNS1123Label(r.WorkloadNamespace); len(problems) > 0 {
		return fmt.Errorf("invalid workload namespace %q: %v", r.WorkloadNamespace, problems)
	}
	r.APIReader = mgr.GetAPIReader()
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &plannerv1alpha1.ClusterPlan{},
		executorIndex, planExecutorKeys); err != nil {
		return err
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&plannerv1alpha1.ClusterPlan{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Owns(&dynamov1beta1.DynamoGraphDeployment{}).
		Watches(&plannerv1alpha1.InferenceProfile{}, handler.EnqueueRequestsFromMapFunc(r.plansForProfile),
			builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Named("clusterplan").
		Complete(r)
}
