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

	dynamov1beta1 "github.com/ai-dynamo/dynamo/deploy/operator/api/v1beta1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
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

// Reconcile creates new ranks, updates retained ranks' chain bounds, and removes obsolete owned resources.
func (r *ClusterPlanReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	plan := &plannerv1alpha1.ClusterPlan{}
	if err := r.Get(ctx, req.NamespacedName, plan); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !plan.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}
	ranks, err := r.prepareRanks(ctx, plan)
	if err != nil {
		return r.complete(ctx, plan, false, false, "InvalidPlan", err)
	}
	// Persist profile resolutions before creating anything, including across a crash between writes.
	if err := r.checkpointRanks(ctx, plan, ranks); err != nil {
		return ctrl.Result{}, err
	}
	ready, err := r.applyRanks(ctx, plan, ranks)
	if err != nil {
		return r.complete(ctx, plan, false, false, "ApplyFailed", err)
	}
	pruning, err := r.pruneRanks(ctx, plan, ranks)
	if err != nil {
		return r.complete(ctx, plan, false, false, "PruneFailed", err)
	}
	states := make([]plannerv1alpha1.RankStatus, 0, len(ranks))
	for _, rank := range ranks {
		states = append(states, rank.status)
	}
	if err := r.saveRanks(ctx, plan, states); err != nil {
		return ctrl.Result{}, err
	}
	return r.complete(ctx, plan, true, ready && !pruning, "Reconciled", nil)
}

type rankKey struct{ job, rank string }

type preparedRank struct {
	spec    plannerv1alpha1.RankSpec
	status  plannerv1alpha1.RankStatus
	adapter inference.Adapter
	desired client.Object
}

// Essentially a loop that produces []preparedRank, one entry for each rank in ClusterPlanSpec.Ranks
func (r *ClusterPlanReconciler) prepareRanks(
	ctx context.Context, plan *plannerv1alpha1.ClusterPlan,
) ([]preparedRank, error) {
	previous := make(map[rankKey]plannerv1alpha1.RankStatus, len(plan.Status.Ranks))
	for _, state := range plan.Status.Ranks {
		previous[rankKey{state.JobID, state.RankID}] = state
	}
	ranks := make([]preparedRank, 0, len(plan.Spec.Ranks))
	for _, spec := range plan.Spec.Ranks {
		rank, err := r.prepareRank(ctx, plan, spec, previous)
		if err != nil {
			return nil, fmt.Errorf("rank %s/%s: %w", spec.JobID, spec.RankID, err)
		}
		ranks = append(ranks, rank)
	}
	return ranks, nil
}

// Takes in one RankSpec and rebuilds the desired downsteam object (in-memory, not applied)
// Passing in `previous` enforces using the old snapshotted profile + execution hash checking
func (r *ClusterPlanReconciler) prepareRank(
	ctx context.Context, plan *plannerv1alpha1.ClusterPlan, spec plannerv1alpha1.RankSpec,
	previous map[rankKey]plannerv1alpha1.RankStatus,
) (preparedRank, error) {
	adapter, err := inference.ForRank(spec)
	if err != nil {
		return preparedRank{}, &configurationError{err}
	}
	hash := inference.ExecutionHash(spec)
	state, exists := previous[rankKey{spec.JobID, spec.RankID}]
	if exists {
		if state.ExecutionHash != hash {
			return preparedRank{}, &configurationError{fmt.Errorf("execution configuration changed; use a new rank-id")}
		}
	} else {
		profile, err := r.resolveProfile(ctx, spec.Executors, adapter.DefaultProfileName())
		if err != nil {
			return preparedRank{}, err
		}
		state = plannerv1alpha1.RankStatus{
			JobID: spec.JobID, RankID: spec.RankID, ExecutionHash: hash,
			ProfileName: profile.Name, ProfileGeneration: profile.Generation,
			Profile: *profile.Spec.DeepCopy(),
		}
	}

	// In all cases, rebuild downstream resource
	desired, err := adapter.Build(plan, spec, &state.Profile)
	if err != nil {
		return preparedRank{}, &configurationError{err}
	}
	if !exists {
		gvk := desired.GetObjectKind().GroupVersionKind()
		state.Resource = plannerv1alpha1.RankResourceReference{
			APIVersion: gvk.GroupVersion().String(), Kind: gvk.Kind,
			Namespace: r.WorkloadNamespace, Name: desired.GetName(),
		}
	}

	// Maintain stable name (in case Build() comes up with a new name)
	desired.SetName(state.Resource.Name)
	desired.SetNamespace(state.Resource.Namespace)
	if err := controllerutil.SetControllerReference(plan, desired, r.Scheme); err != nil {
		return preparedRank{}, err
	}
	return preparedRank{spec: spec, status: state, adapter: adapter, desired: desired}, nil
}

// Appends RankStatus of ranks not currently found in ClusterPlanStatus
// Existing ones are NOT modified (RankStatus should not change after first execution)
func (r *ClusterPlanReconciler) checkpointRanks(
	ctx context.Context, plan *plannerv1alpha1.ClusterPlan, ranks []preparedRank,
) error {
	states := append([]plannerv1alpha1.RankStatus(nil), plan.Status.Ranks...)
	known := make(map[rankKey]bool, len(states))
	for _, state := range states {
		known[rankKey{state.JobID, state.RankID}] = true
	}
	for _, rank := range ranks {
		if !known[rankKey{rank.spec.JobID, rank.spec.RankID}] {
			states = append(states, rank.status)
		}
	}
	return r.saveRanks(ctx, plan, states)
}

func (r *ClusterPlanReconciler) applyRanks(
	ctx context.Context, plan *plannerv1alpha1.ClusterPlan, ranks []preparedRank,
) (bool, error) {
	ready := true
	for _, rank := range ranks {
		rankReady, err := r.applyRank(ctx, plan, rank)
		if err != nil {
			return false, err
		}
		ready = ready && rankReady
	}
	return ready, nil
}

// Cases for the return behaviour:
// false, err - Several error conditions:
// - some error when doing Get, found but not controlled, already terminating,
// false, nil - Creation succeeded.
func (r *ClusterPlanReconciler) applyRank(
	ctx context.Context, plan *plannerv1alpha1.ClusterPlan, rank preparedRank,
) (bool, error) {
	existing := rank.desired.DeepCopyObject().(client.Object)
	key := client.ObjectKeyFromObject(existing)
	if err := r.Get(ctx, key, existing); err != nil {
		if !apierrors.IsNotFound(err) {
			return false, err
		}
		// Create fails on a name collision; it cannot adopt a concurrently created object.
		return false, r.Create(ctx, rank.desired)
	}
	if !metav1.IsControlledBy(existing, plan) {
		return false, fmt.Errorf("resource %s is not controlled by this ClusterPlan", key)
	}
	if !existing.GetDeletionTimestamp().IsZero() {
		return false, fmt.Errorf("resource %s is still terminating", key)
	}
	before := existing.DeepCopyObject().(client.Object)
	changed, err := rank.adapter.SetReplicas(existing, rank.spec.MinChains, rank.spec.MaxChains)
	if err != nil {
		return false, err
	}
	if changed {
		if err := r.Patch(ctx, existing, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})); err != nil {
			return false, err
		}
	}
	return rank.adapter.Ready(existing), nil
}

// Deletes all objects that are (1) Controller owned by this ClusterPlan AND (2) Not in the rank list
// It's currently DGD specific
func (r *ClusterPlanReconciler) pruneRanks(
	ctx context.Context, plan *plannerv1alpha1.ClusterPlan, ranks []preparedRank,
) (bool, error) {
	desired := make(map[client.ObjectKey]bool, len(ranks))
	for _, rank := range ranks {
		desired[client.ObjectKeyFromObject(rank.desired)] = true
	}
	var deployments dynamov1beta1.DynamoGraphDeploymentList
	if err := r.List(ctx, &deployments); err != nil {
		return false, err
	}
	pending := false
	for i := range deployments.Items {
		deployment := &deployments.Items[i]
		if !metav1.IsControlledBy(deployment, plan) || desired[client.ObjectKeyFromObject(deployment)] {
			continue
		}
		pending = true
		if deployment.DeletionTimestamp.IsZero() {
			err := r.Delete(ctx, deployment, client.Preconditions{UID: &deployment.UID})
			if client.IgnoreNotFound(err) != nil {
				return false, err
			}
		}
	}
	return pending, nil
}

// Replaces the Ranks field of ClusterPlanStatus then calls updateStatus()
func (r *ClusterPlanReconciler) saveRanks(
	ctx context.Context, plan *plannerv1alpha1.ClusterPlan, ranks []plannerv1alpha1.RankStatus,
) error {
	if len(ranks) == 0 {
		ranks = nil
	}
	status := plan.Status.DeepCopy()
	status.Ranks = ranks
	return r.updateStatus(ctx, plan, *status)
}

func (r *ClusterPlanReconciler) updateStatus(
	ctx context.Context, plan *plannerv1alpha1.ClusterPlan, status plannerv1alpha1.ClusterPlanStatus,
) error {
	if equality.Semantic.DeepEqual(plan.Status, status) {
		return nil
	}
	updated := plan.DeepCopy()
	updated.Status = status
	if err := r.Status().Patch(ctx, updated, client.MergeFromWithOptions(plan, client.MergeFromWithOptimisticLock{})); err != nil {
		return err
	}
	*plan = *updated
	return nil
}

func (r *ClusterPlanReconciler) complete(
	ctx context.Context, plan *plannerv1alpha1.ClusterPlan, applied, ready bool, reason string, reconcileErr error,
) (ctrl.Result, error) {
	status := plan.Status.DeepCopy()
	status.ObservedGeneration = plan.Generation
	appliedCondition := metav1.Condition{
		Type: "Applied", Status: metav1.ConditionFalse, Reason: reason,
		ObservedGeneration: plan.Generation, Message: "Desired resources have not been applied",
	}
	readyCondition := metav1.Condition{
		Type: "Ready", Status: metav1.ConditionFalse, Reason: "WaitingForDynamo",
		ObservedGeneration: plan.Generation, Message: "Waiting for current-generation Dynamo readiness and cleanup",
	}
	if applied {
		appliedCondition.Status = metav1.ConditionTrue
		appliedCondition.Message = "Desired resources have been applied"
	}
	if ready {
		readyCondition.Status = metav1.ConditionTrue
		readyCondition.Reason = "Ready"
		readyCondition.Message = "All ranks are ready"
	}
	if reconcileErr != nil {
		appliedCondition.Message = reconcileErr.Error()
		readyCondition.Reason = reason
		readyCondition.Message = reconcileErr.Error()
	}
	meta.SetStatusCondition(&status.Conditions, appliedCondition)
	meta.SetStatusCondition(&status.Conditions, readyCondition)
	if err := r.updateStatus(ctx, plan, *status); err != nil {
		return ctrl.Result{}, errors.Join(reconcileErr, err)
	}
	if _, invalid := errors.AsType[*configurationError](reconcileErr); invalid {
		return ctrl.Result{}, nil
	}
	return ctrl.Result{}, reconcileErr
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
