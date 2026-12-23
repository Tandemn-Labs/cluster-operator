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
	"testing"

	plannerv1alpha1 "github.com/Tandemn-Labs/cluster-operator/api/v1alpha1"
	"github.com/Tandemn-Labs/cluster-operator/internal/inference"
	dynamov1beta1 "github.com/ai-dynamo/dynamo/deploy/operator/api/v1beta1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

var errInjectedWrite = errors.New("injected write failure")

const (
	unitWorkloadNamespace = "workloads"
	unitWorkerImage       = "worker:1.7.0"
)

type writeFailures struct {
	client.Client
	failCreateKind string
	failCreateName string
	failDeleteKind string
	failPatchKind  string
	failStatus     bool
	creates        int
	patches        int
	statusPatches  int
}

func (c *writeFailures) Create(ctx context.Context, object client.Object, opts ...client.CreateOption) error {
	c.creates++
	gvk, err := c.GroupVersionKindFor(object)
	if err != nil {
		return err
	}
	if gvk.Kind == c.failCreateKind &&
		(c.failCreateName == "" || object.GetName() == c.failCreateName) {
		return errInjectedWrite
	}
	object.SetUID(types.UID(fmt.Sprintf("resource-%d", c.creates)))
	if _, dgd := object.(*dynamov1beta1.DynamoGraphDeployment); dgd {
		object.SetGeneration(1)
	}
	return c.Client.Create(ctx, object, opts...)
}

func (c *writeFailures) Patch(ctx context.Context, object client.Object, patch client.Patch, opts ...client.PatchOption) error {
	c.patches++
	gvk, err := c.GroupVersionKindFor(object)
	if err != nil {
		return err
	}
	if gvk.Kind == c.failPatchKind {
		return errInjectedWrite
	}
	return c.Client.Patch(ctx, object, patch, opts...)
}

func (c *writeFailures) Delete(ctx context.Context, object client.Object, opts ...client.DeleteOption) error {
	options := (&client.DeleteOptions{}).ApplyOptions(opts)
	if options.Preconditions == nil || options.Preconditions.UID == nil || *options.Preconditions.UID != object.GetUID() {
		return fmt.Errorf("delete must be fenced by the observed UID")
	}
	gvk, err := c.GroupVersionKindFor(object)
	if err != nil {
		return err
	}
	if gvk.Kind == c.failDeleteKind {
		return errInjectedWrite
	}
	return c.Client.Delete(ctx, object, opts...)
}

func (c *writeFailures) Status() client.SubResourceWriter {
	return &statusFailures{SubResourceWriter: c.Client.Status(), client: c}
}

type statusFailures struct {
	client.SubResourceWriter
	client *writeFailures
}

func (s *statusFailures) Patch(
	ctx context.Context, object client.Object, patch client.Patch, opts ...client.SubResourcePatchOption,
) error {
	s.client.statusPatches++
	if s.client.failStatus {
		return errInjectedWrite
	}
	return s.SubResourceWriter.Patch(ctx, object, patch, opts...)
}

// Both resource kinds intentionally share a Kubernetes name.
type twoResourceAdapter struct{}

func (twoResourceAdapter) DefaultProfileName() string { return inference.DefaultDynamoProfile }

func (twoResourceAdapter) PodRequirements(rank plannerv1alpha1.RankSpec) ([]plannerv1alpha1.PodRequirement, error) {
	return (inference.Dynamo{}).PodRequirements(rank)
}

func (twoResourceAdapter) Build(
	plan *plannerv1alpha1.ClusterPlan, rank plannerv1alpha1.RankSpec, profile *plannerv1alpha1.InferenceProfileSpec,
) ([]inference.Resource, error) {
	name := inference.ResourceName(plan, rank)
	return []inference.Resource{
		{Key: "config", Object: &corev1.ConfigMap{
			Name: name, Data: map[string]string{"image": profile.Dynamo.Worker.Image},
		}},
		{Key: "service", Object: &corev1.Service{
			Name: name, Spec: corev1.ServiceSpec{Selector: map[string]string{"rank": name}},
		}},
	}, nil
}

func (twoResourceAdapter) ReconcileResource(
	live, desired client.Object, _ plannerv1alpha1.RankSpec,
) (bool, error) {
	switch current := live.(type) {
	case *corev1.ConfigMap:
		want := desired.(*corev1.ConfigMap)
		changed := !maps.Equal(current.Data, want.Data)
		current.Data = maps.Clone(want.Data)
		return changed, nil
	case *corev1.Service:
		want := desired.(*corev1.Service)
		changed := !equality.Semantic.DeepEqual(current.Spec, want.Spec)
		current.Spec = *want.Spec.DeepCopy()
		return changed, nil
	default:
		return false, fmt.Errorf("unexpected test resource %T", live)
	}
}

func (twoResourceAdapter) Readiness(resources []inference.Resource) metav1.Condition {
	if len(resources) != 2 {
		return metav1.Condition{Status: metav1.ConditionFalse, Reason: "MissingResource", Message: "Expected both resources"}
	}
	return metav1.Condition{Status: metav1.ConditionTrue, Reason: plannerv1alpha1.ConditionReady, Message: "Both resources ready"}
}

func fakeReconciler(t *testing.T) (*ClusterPlanReconciler, *plannerv1alpha1.ClusterPlan, *writeFailures) {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, register := range []func(*runtime.Scheme) error{
		corev1.AddToScheme, plannerv1alpha1.AddToScheme, dynamov1beta1.AddToScheme,
	} {
		if err := register(scheme); err != nil {
			t.Fatal(err)
		}
	}
	plan := &plannerv1alpha1.ClusterPlan{
		Name: "plan", UID: "plan-uid", Generation: 1,
		Spec: plannerv1alpha1.ClusterPlanSpec{
			PlanID: 1, ClusterID: "cluster", Ranks: []plannerv1alpha1.RankSpec{controllerRank("rank", true)},
		},
	}
	profile := &plannerv1alpha1.InferenceProfile{
		Name: inference.DefaultDynamoProfile, Namespace: unitWorkloadNamespace,
		Spec: plannerv1alpha1.InferenceProfileSpec{
			Framework: "nvidia-dynamo", Engine: "vllm", EngineVersion: testEngineVersion,
			Dynamo: &plannerv1alpha1.DynamoProfileSpec{
				RuntimeVersion: "1.7.0",
				Frontend:       plannerv1alpha1.DynamoComponentProfile{Image: "frontend:1.7.0"},
				Planner:        plannerv1alpha1.DynamoComponentProfile{Image: "planner:1.7.0"},
				Worker:         plannerv1alpha1.DynamoComponentProfile{Image: unitWorkerImage},
			},
		},
	}
	base := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&plannerv1alpha1.ClusterPlan{}, &dynamov1beta1.DynamoGraphDeployment{}).
		WithObjects(plan, profile).Build()
	if err := base.Get(t.Context(), client.ObjectKeyFromObject(plan), plan); err != nil {
		t.Fatal(err)
	}
	writes := &writeFailures{Client: base}
	return &ClusterPlanReconciler{
		Client: writes, APIReader: base, Scheme: scheme, WorkloadNamespace: profile.Namespace,
	}, plan, writes
}

func TestPartialRankResourcesRecoverFromCheckpoint(t *testing.T) {
	ctx := t.Context()
	r, plan, writes := fakeReconciler(t)
	spec := plan.Spec.Ranks[0]
	state := plannerv1alpha1.RankStatus{JobID: spec.JobID, RankID: spec.RankID}
	writes.failCreateKind = "Service"
	if _, err := r.reconcileRank(ctx, plan, spec, twoResourceAdapter{}, &state); !errors.Is(err, errInjectedWrite) {
		t.Fatalf("expected partial creation failure, got %v", err)
	}
	if len(state.Resources) != 2 || state.Resolution == nil || meta.IsStatusConditionTrue(state.Conditions, "Applied") {
		t.Fatal("partial creation lost the complete inventory, resolution, or failure outcome")
	}
	status := plan.Status.DeepCopy()
	status.Ranks = []plannerv1alpha1.RankStatus{state}
	if err := r.updateStatus(ctx, plan, *status); err != nil {
		t.Fatal(err)
	}
	key := client.ObjectKey{Namespace: unitWorkloadNamespace, Name: inference.ResourceName(plan, spec)}
	first := &corev1.ConfigMap{}
	if err := writes.Get(ctx, key, first); err != nil {
		t.Fatal(err)
	}
	profile := &plannerv1alpha1.InferenceProfile{}
	if err := writes.Get(ctx, client.ObjectKey{Namespace: unitWorkloadNamespace, Name: inference.DefaultDynamoProfile}, profile); err != nil {
		t.Fatal(err)
	}
	profile.Spec.Dynamo.Worker.Image = "worker:changed"
	if err := writes.Update(ctx, profile); err != nil {
		t.Fatal(err)
	}

	restarted := &ClusterPlanReconciler{
		Client: writes, APIReader: writes.Client, Scheme: r.Scheme, WorkloadNamespace: "changed-namespace",
	}
	recovered := &plannerv1alpha1.ClusterPlan{}
	if err := writes.Get(ctx, client.ObjectKeyFromObject(plan), recovered); err != nil {
		t.Fatal(err)
	}
	state = *recovered.Status.Ranks[0].DeepCopy()
	writes.failCreateKind = ""
	if pending, err := restarted.reconcileRank(ctx, recovered, spec, twoResourceAdapter{}, &state); err != nil || pending {
		t.Fatalf("resume: pending=%t, err=%v", pending, err)
	}
	current := &corev1.ConfigMap{}
	if err := writes.Get(ctx, key, current); err != nil {
		t.Fatal(err)
	}
	if current.UID != first.UID || current.ResourceVersion != first.ResourceVersion || current.Data["image"] != unitWorkerImage {
		t.Fatal("resume changed an existing resource or abandoned the frozen profile")
	}
	service := &corev1.Service{}
	if err := writes.Get(ctx, key, service); err != nil {
		t.Fatal(err)
	}
	if !metav1.IsControlledBy(service, recovered) || service.Annotations[inference.RankAnnotation] != spec.RankID {
		t.Fatal("the second resource lacks rank identity or controller ownership")
	}
	if !meta.IsStatusConditionTrue(state.Conditions, "Applied") || !meta.IsStatusConditionTrue(state.Conditions, "Ready") {
		t.Fatal("a fully applied rank did not recover its conditions")
	}
}

func TestMultiResourceDriftAndIdentity(t *testing.T) {
	ctx := t.Context()
	r, plan, writes := fakeReconciler(t)
	spec := plan.Spec.Ranks[0]
	state := plannerv1alpha1.RankStatus{JobID: spec.JobID, RankID: spec.RankID}
	if _, err := r.reconcileRank(ctx, plan, spec, twoResourceAdapter{}, &state); err != nil {
		t.Fatal(err)
	}
	key := client.ObjectKey{Namespace: unitWorkloadNamespace, Name: inference.ResourceName(plan, spec)}
	current, service := &corev1.ConfigMap{}, &corev1.Service{}
	if err := writes.Get(ctx, key, current); err != nil {
		t.Fatal(err)
	}
	firstUID := current.UID
	if err := writes.Get(ctx, key, service); err != nil {
		t.Fatal(err)
	}
	current.Data["image"] = "drifted"
	if err := writes.Update(ctx, current); err != nil {
		t.Fatal(err)
	}
	if err := writes.Client.Delete(ctx, service); err != nil {
		t.Fatal(err)
	}
	if _, err := r.reconcileRank(ctx, plan, spec, twoResourceAdapter{}, &state); err != nil {
		t.Fatal(err)
	}
	recreated := &corev1.Service{}
	if err := writes.Get(ctx, key, recreated); err != nil {
		t.Fatal(err)
	}
	if recreated.UID == service.UID {
		t.Fatal("missing resource was not recreated")
	}
	if err := writes.Get(ctx, key, current); err != nil {
		t.Fatal(err)
	}
	if current.UID != firstUID || current.Data["image"] != unitWorkerImage {
		t.Fatal("drift repair replaced the surviving resource or used an updated profile")
	}
	creates, patches := writes.creates, writes.patches
	if _, err := r.reconcileRank(ctx, plan, spec, twoResourceAdapter{}, &state); err != nil {
		t.Fatal(err)
	}
	if writes.creates != creates || writes.patches != patches {
		t.Fatal("repeated reconciliation wrote unchanged resources")
	}

	resources, err := (twoResourceAdapter{}).Build(plan, spec, &state.Resolution.Profile)
	if err != nil {
		t.Fatal(err)
	}
	slices.Reverse(resources)
	for _, resource := range resources {
		resource.Object.SetName("different-rendered-name")
	}
	r.WorkloadNamespace = "changed-namespace"
	if _, err := r.prepareResources(plan, spec, &state, resources); err != nil {
		t.Fatal(err)
	}
	for _, resource := range resources {
		if client.ObjectKeyFromObject(resource.Object) != key {
			t.Fatal("collection order or rendered names changed a checkpointed identity")
		}
	}
}

func TestCheckpointFailurePreventsCreation(t *testing.T) {
	r, plan, writes := fakeReconciler(t)
	writes.failStatus = true
	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(plan)})
	if _, checkpointFailed := errors.AsType[*checkpointError](err); !checkpointFailed ||
		!errors.Is(err, errInjectedWrite) || writes.creates != 0 {
		t.Fatalf("checkpoint failure must stop dependent writes: err=%v, creates=%d", err, writes.creates)
	}
	if err := writes.Get(t.Context(), client.ObjectKeyFromObject(plan), plan); err != nil {
		t.Fatal(err)
	}
	if len(plan.Status.Ranks) != 0 {
		t.Fatal("failed checkpoint persisted a resolution")
	}
	writes.failStatus = false
	if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(plan)}); err != nil {
		t.Fatal(err)
	}
	if writes.creates != 1 {
		t.Fatal("reconciliation did not recover after a failed checkpoint")
	}
}

func TestResourceInventoryRejectsInvalidOrChangedIdentities(t *testing.T) {
	r, plan, _ := fakeReconciler(t)
	spec := plan.Spec.Ranks[0]
	for _, tc := range []struct {
		name      string
		resources []inference.Resource
	}{
		{"empty", nil},
		{"missing object", []inference.Resource{{Key: "missing-object"}}},
		{"missing key", []inference.Resource{{Object: &corev1.ConfigMap{Name: "missing-key"}}}},
		{"duplicate keys", []inference.Resource{
			{Key: "duplicate-key", Object: &corev1.ConfigMap{Name: "one"}},
			{Key: "duplicate-key", Object: &corev1.Service{Name: "two"}},
		}},
		{"duplicate identities", []inference.Resource{
			{Key: "one", Object: &corev1.ConfigMap{Name: "duplicate-name"}},
			{Key: "two", Object: &corev1.ConfigMap{Name: "duplicate-name"}},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := r.prepareResources(plan, spec, &plannerv1alpha1.RankStatus{}, tc.resources); err == nil {
				t.Fatal("accepted an invalid resource inventory")
			}
		})
	}
	profile := &plannerv1alpha1.InferenceProfileSpec{
		Dynamo: &plannerv1alpha1.DynamoProfileSpec{Worker: plannerv1alpha1.DynamoComponentProfile{Image: unitWorkerImage}},
	}
	resources, err := (twoResourceAdapter{}).Build(plan, spec, profile)
	if err != nil {
		t.Fatal(err)
	}
	state := plannerv1alpha1.RankStatus{}
	state.Resources, err = r.prepareResources(plan, spec, &state, resources)
	if err != nil {
		t.Fatal(err)
	}
	state.Resolution = &plannerv1alpha1.RankResolution{Profile: *profile}
	for _, tc := range []struct {
		name   string
		change func([]inference.Resource) []inference.Resource
	}{
		{"removed key", func(resources []inference.Resource) []inference.Resource { return resources[:1] }},
		{"changed key", func(resources []inference.Resource) []inference.Resource {
			resources[0].Key = "different"
			return resources
		}},
		{"changed kind", func(resources []inference.Resource) []inference.Resource {
			resources[0].Object = &corev1.Service{Name: "different"}
			return resources
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resources, err := (twoResourceAdapter{}).Build(plan, spec, profile)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := r.prepareResources(plan, spec, &state, tc.change(resources)); err == nil {
				t.Fatal("accepted a changed checkpointed identity")
			}
		})
	}
}

func TestDriftRepairFailureIsRecordedAndRecovers(t *testing.T) {
	ctx := t.Context()
	r, plan, writes := fakeReconciler(t)
	request := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(plan)}
	if _, err := r.Reconcile(ctx, request); err != nil {
		t.Fatal(err)
	}
	key := client.ObjectKey{Namespace: unitWorkloadNamespace, Name: inference.ResourceName(plan, plan.Spec.Ranks[0])}
	dgd := &dynamov1beta1.DynamoGraphDeployment{}
	if err := writes.Get(ctx, key, dgd); err != nil {
		t.Fatal(err)
	}
	uid := dgd.UID
	worker := dgd.GetComponentByName("worker")
	worker.Replicas = new(int32(4))
	worker.PodTemplate.Spec.Containers[0].Image = "drifted:1.7.0"
	if err := writes.Update(ctx, dgd); err != nil {
		t.Fatal(err)
	}
	writes.failPatchKind = "DynamoGraphDeployment"
	if _, err := r.Reconcile(ctx, request); !errors.Is(err, errInjectedWrite) {
		t.Fatalf("expected failed repair, got %v", err)
	}
	if err := writes.Get(ctx, client.ObjectKeyFromObject(plan), plan); err != nil {
		t.Fatal(err)
	}
	state := plan.Status.Ranks[0]
	if meta.FindStatusCondition(state.Conditions, "Applied").Reason != "ApplyFailed" ||
		state.Resolution == nil || len(state.Resources) != 1 {
		t.Fatal("a failed drift repair lost its outcome or recovery state")
	}
	writes.failPatchKind = ""
	if _, err := r.Reconcile(ctx, request); err != nil {
		t.Fatal(err)
	}
	if err := writes.Get(ctx, key, dgd); err != nil {
		t.Fatal(err)
	}
	worker = dgd.GetComponentByName("worker")
	if dgd.UID != uid || *worker.Replicas != 4 || worker.PodTemplate.Spec.Containers[0].Image != unitWorkerImage {
		t.Fatal("repair recovery did not preserve identity, autoscaled replicas, and the frozen profile")
	}
}

func TestRankErrorsDoNotSuppressRetriesOrIndependentProgress(t *testing.T) {
	ctx := t.Context()
	r, plan, writes := fakeReconciler(t)
	invalid, failed, valid := controllerRank("invalid", true), controllerRank("failed", true), controllerRank("valid", true)
	invalid.MinChains = 0
	plan.Spec.Ranks = []plannerv1alpha1.RankSpec{invalid, failed, valid}
	if err := writes.Update(ctx, plan); err != nil {
		t.Fatal(err)
	}
	writes.failCreateKind, writes.failCreateName = "DynamoGraphDeployment", inference.ResourceName(plan, failed)
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(plan)}); !errors.Is(err, errInjectedWrite) {
		t.Fatalf("a configuration error suppressed the transient retry: %v", err)
	}
	if err := writes.Get(ctx, client.ObjectKeyFromObject(plan), plan); err != nil {
		t.Fatal(err)
	}
	if len(plan.Status.Ranks) != 3 {
		t.Fatal("failed ranks disappeared from status")
	}
	if state := plan.Status.Ranks[0]; state.Resolution != nil ||
		meta.FindStatusCondition(state.Conditions, "Applied").Reason != "BuildFailed" {
		t.Fatal("initialization failure was not recorded independently")
	}
	if state := plan.Status.Ranks[1]; state.Resolution == nil ||
		meta.FindStatusCondition(state.Conditions, "Applied").Reason != "ApplyFailed" {
		t.Fatal("creation failure lost its durable resolution or outcome")
	}
	if !meta.IsStatusConditionTrue(plan.Status.Ranks[2].Conditions, "Applied") {
		t.Fatal("a rank after a transient failure did not reconcile")
	}
}

func TestRemovedRankCleanupContinuesAfterFailure(t *testing.T) {
	ctx := t.Context()
	r, plan, writes := fakeReconciler(t)
	spec := plan.Spec.Ranks[0]
	state := plannerv1alpha1.RankStatus{JobID: spec.JobID, RankID: spec.RankID}
	if _, err := r.reconcileRank(ctx, plan, spec, twoResourceAdapter{}, &state); err != nil {
		t.Fatal(err)
	}
	plan.Spec.Ranks = nil
	if err := writes.Update(ctx, plan); err != nil {
		t.Fatal(err)
	}
	writes.failDeleteKind = "ConfigMap"
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(plan)}); !errors.Is(err, errInjectedWrite) {
		t.Fatalf("expected cleanup failure, got %v", err)
	}
	key := client.ObjectKey{Namespace: unitWorkloadNamespace, Name: inference.ResourceName(plan, spec)}
	if err := writes.Get(ctx, key, &corev1.Service{}); !apierrors.IsNotFound(err) {
		t.Fatalf("one failed deletion blocked the other resource: %v", err)
	}
	if err := writes.Get(ctx, client.ObjectKeyFromObject(plan), plan); err != nil {
		t.Fatal(err)
	}
	if len(plan.Status.Ranks) != 1 || meta.FindStatusCondition(plan.Status.Ranks[0].Conditions, "Applied").Reason != "DeleteFailed" {
		t.Fatal("cleanup failure was not retained")
	}
	config := &corev1.ConfigMap{}
	if err := writes.Get(ctx, key, config); err != nil {
		t.Fatal(err)
	}
	config.Finalizers = []string{"test.tandemn.com/hold"}
	if err := writes.Update(ctx, config); err != nil {
		t.Fatal(err)
	}
	writes.failDeleteKind = ""
	if result, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(plan)}); err != nil ||
		result.RequeueAfter == 0 {
		t.Fatalf("terminating resources need a pending retry: result=%v, err=%v", result, err)
	}
	if err := writes.Get(ctx, client.ObjectKeyFromObject(plan), plan); err != nil {
		t.Fatal(err)
	}
	if len(plan.Status.Ranks) != 1 || meta.FindStatusCondition(plan.Status.Ranks[0].Conditions, "Ready").Reason != "Deleting" ||
		meta.IsStatusConditionTrue(plan.Status.Conditions, "Ready") {
		t.Fatal("terminating resources were forgotten or reported ready")
	}
	if err := writes.Get(ctx, key, config); err != nil {
		t.Fatal(err)
	}
	config.Finalizers = nil
	if err := writes.Update(ctx, config); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(plan)}); err != nil {
		t.Fatal(err)
	}
	if err := writes.Get(ctx, client.ObjectKeyFromObject(plan), plan); err != nil {
		t.Fatal(err)
	}
	if len(plan.Status.Ranks) != 0 || !meta.IsStatusConditionTrue(plan.Status.Conditions, "Ready") {
		t.Fatal("completed cleanup did not retire the rank")
	}
}

func TestCleanupProtectsForeignResources(t *testing.T) {
	ctx := t.Context()
	r, plan, writes := fakeReconciler(t)
	spec := plan.Spec.Ranks[0]
	state := plannerv1alpha1.RankStatus{JobID: spec.JobID, RankID: spec.RankID}
	resources, err := (twoResourceAdapter{}).Build(plan, spec, &plannerv1alpha1.InferenceProfileSpec{
		Dynamo: &plannerv1alpha1.DynamoProfileSpec{Worker: plannerv1alpha1.DynamoComponentProfile{Image: "worker"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	state.Resources, err = r.prepareResources(plan, spec, &state, resources)
	if err != nil {
		t.Fatal(err)
	}
	resources[0].Object.SetOwnerReferences(nil)
	for _, resource := range resources {
		if err := writes.Create(ctx, resource.Object); err != nil {
			t.Fatal(err)
		}
	}
	foreign := resources[0].Object.DeepCopyObject().(client.Object)
	if _, err := r.deleteRank(ctx, plan, &state); err == nil {
		t.Fatal("conflicting ownership was not reported")
	}
	if err := writes.Get(ctx, client.ObjectKeyFromObject(foreign), resources[0].Object); err != nil {
		t.Fatal(err)
	}
	if resources[0].Object.GetResourceVersion() != foreign.GetResourceVersion() {
		t.Fatal("cleanup mutated a foreign resource")
	}
	if err := writes.Get(ctx, client.ObjectKeyFromObject(resources[1].Object), &corev1.Service{}); !apierrors.IsNotFound(err) {
		t.Fatalf("foreign ownership blocked independent deletion: %v", err)
	}
}

func TestReconcileNoOpDoesNotWriteStatusOrResources(t *testing.T) {
	ctx := t.Context()
	r, plan, writes := fakeReconciler(t)
	request := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(plan)}
	if _, err := r.Reconcile(ctx, request); err != nil {
		t.Fatal(err)
	}
	dgd := &dynamov1beta1.DynamoGraphDeployment{}
	key := client.ObjectKey{Namespace: unitWorkloadNamespace, Name: inference.ResourceName(plan, plan.Spec.Ranks[0])}
	if err := writes.Get(ctx, key, dgd); err != nil {
		t.Fatal(err)
	}
	dgd.Status.ObservedGeneration = dgd.Generation
	dgd.Status.Conditions = []metav1.Condition{{
		Type: plannerv1alpha1.ConditionReady, Status: metav1.ConditionTrue,
		Reason: plannerv1alpha1.ConditionReady, Message: "Ready", ObservedGeneration: dgd.Generation,
	}}
	if err := writes.Status().Update(ctx, dgd); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, request); err != nil {
		t.Fatal(err)
	}
	creates, patches, statusPatches := writes.creates, writes.patches, writes.statusPatches
	if result, err := r.Reconcile(ctx, request); err != nil || result.RequeueAfter != 0 {
		t.Fatalf("ready no-op: result=%v, err=%v", result, err)
	}
	if writes.creates != creates || writes.patches != patches || writes.statusPatches != statusPatches {
		t.Fatal("a ready no-op wrote resources or status")
	}
}

func TestRankFootprintIsCheckpointedAndFrozen(t *testing.T) {
	r, plan, writes := fakeReconciler(t)
	request := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(plan)}
	if _, err := r.Reconcile(t.Context(), request); err != nil {
		t.Fatal(err)
	}
	if err := writes.Get(t.Context(), client.ObjectKeyFromObject(plan), plan); err != nil {
		t.Fatal(err)
	}
	resolution := plan.Status.Ranks[0].Resolution
	if resolution.WorkloadType != plan.Spec.Ranks[0].Type || len(resolution.PodRequirements) != 1 ||
		resolution.PodRequirements[0].AcceleratorCount != 4 {
		t.Fatalf("rank checkpoint lacks its chain footprint: %v", resolution)
	}
	before := resolution.DeepCopy()
	plan.Spec.Ranks[0].MinChains, plan.Spec.Ranks[0].MaxChains = 2, 9
	if err := writes.Update(t.Context(), plan); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(t.Context(), request); err != nil {
		t.Fatal(err)
	}
	if err := writes.Get(t.Context(), client.ObjectKeyFromObject(plan), plan); err != nil {
		t.Fatal(err)
	}
	if !equality.Semantic.DeepEqual(before, plan.Status.Ranks[0].Resolution) {
		t.Fatal("replica updates changed the frozen footprint")
	}
}

func TestRemovedRankWaitsForDescendantPods(t *testing.T) {
	r, plan, writes := fakeReconciler(t)
	request := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(plan)}
	if _, err := r.Reconcile(t.Context(), request); err != nil {
		t.Fatal(err)
	}
	pod := &corev1.Pod{
		Name: "worker", Namespace: unitWorkloadNamespace,
		Labels:      map[string]string{inference.PlanUIDLabel: string(plan.UID)},
		Annotations: map[string]string{inference.JobIDAnnotation: "job", inference.RankAnnotation: "rank"},
	}
	if err := writes.Client.Create(t.Context(), pod); err != nil {
		t.Fatal(err)
	}
	if err := writes.Get(t.Context(), client.ObjectKeyFromObject(plan), plan); err != nil {
		t.Fatal(err)
	}
	plan.Spec.Ranks = nil
	if err := writes.Update(t.Context(), plan); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if result, err := r.Reconcile(t.Context(), request); err != nil || result.RequeueAfter == 0 {
			t.Fatalf("descendant pods must keep rank cleanup pending: result=%v err=%v", result, err)
		}
	}
	if err := writes.Get(t.Context(), client.ObjectKeyFromObject(plan), plan); err != nil {
		t.Fatal(err)
	}
	if len(plan.Status.Ranks) != 1 || len(plan.Status.Ranks[0].Resolution.PodRequirements) == 0 {
		t.Fatal("cleanup discarded the source footprint before Pods released resources")
	}
	if err := writes.Client.Delete(t.Context(), pod); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(t.Context(), request); err != nil {
		t.Fatal(err)
	}
	if err := writes.Get(t.Context(), client.ObjectKeyFromObject(plan), plan); err != nil {
		t.Fatal(err)
	}
	if len(plan.Status.Ranks) != 0 {
		t.Fatal("finished cleanup retained the removed rank")
	}
}
