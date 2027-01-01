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

package inference

import (
	"encoding/json"
	"slices"
	"testing"

	plannerv1alpha1 "github.com/Tandemn-Labs/cluster-operator/api/v1alpha1"
	"github.com/Tandemn-Labs/cluster-operator/internal/kube"
	dynamov1beta1 "github.com/ai-dynamo/dynamo/deploy/operator/api/v1beta1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestDynamoRepairsExecutionDrift(t *testing.T) {
	rank := testRank()
	resources, err := (Dynamo{}).Build(&plannerv1alpha1.ClusterPlan{UID: testPlanUID}, rank, testProfile())
	if err != nil {
		t.Fatal(err)
	}
	desired := resources[0].Object.(*dynamov1beta1.DynamoGraphDeployment)
	desiredBefore := desired.DeepCopy()

	for _, tc := range []struct {
		name          string
		missingWorker bool
		change        func(*dynamov1beta1.DynamoGraphDeployment)
	}{
		{"backend", false, func(d *dynamov1beta1.DynamoGraphDeployment) {
			d.Spec.BackendFramework = "sglang"
		}},
		{"worker image and arguments", false, func(d *dynamov1beta1.DynamoGraphDeployment) {
			main := &d.GetComponentByName(workerComponent).PodTemplate.Spec.Containers[0]
			main.Image = "wrong:1.8.0"
			main.Command = []string{"sh", "-c"}
			main.Args = []string{"run another model"}
		}},
		{"worker placement and parallelism", false, func(d *dynamov1beta1.DynamoGraphDeployment) {
			worker := d.GetComponentByName(workerComponent)
			worker.Multinode = &dynamov1beta1.MultinodeSpec{NodeCount: 3}
			worker.PodTemplate.Spec.NodeSelector[corev1.LabelInstanceTypeStable] = "wrong-instance"
			main := &worker.PodTemplate.Spec.Containers[0]
			main.Resources.Requests[kube.NVIDIAGPUResource] = resource.MustParse("1")
			main.Resources.Limits[kube.NVIDIAGPUResource] = resource.MustParse("1")
		}},
		{"frozen profile settings", false, func(d *dynamov1beta1.DynamoGraphDeployment) {
			pod := d.GetComponentByName(workerComponent).PodTemplate
			pod.Spec.NodeSelector["unexpected"] = "constraint"
			pod.Spec.Containers[0].Env = nil
			pod.Spec.Containers[0].Resources.Requests[corev1.ResourceCPU] = resource.MustParse("2")
			pod.Spec.ServiceAccountName = "unexpected-account"
			pod.Annotations[RankAnnotation] = "another-rank"
		}},
		{"frontend and planner replicas", false, func(d *dynamov1beta1.DynamoGraphDeployment) {
			d.GetComponentByName("frontend").Replicas = new(int32(2))
			d.GetComponentByName(plannerComponent).Replicas = new(int32(0))
		}},
		{"planner rollout and image", false, func(d *dynamov1beta1.DynamoGraphDeployment) {
			pod := d.GetComponentByName(plannerComponent).PodTemplate
			pod.Annotations[deploymentStrategyAnnotation] = "RollingUpdate"
			pod.Spec.Containers[0].Image = "wrong-planner:1.8.0"
		}},
		{"planner execution and bounds", false, func(d *dynamov1beta1.DynamoGraphDeployment) {
			d.GetComponentByName(plannerComponent).PodTemplate.Spec.Containers[0].Args[1] =
				`{"environment":"kubernetes","backend":"vllm","mode":"agg","optimization_target":"load","min_endpoint":99}`
		}},
		{"malformed planner config", false, func(d *dynamov1beta1.DynamoGraphDeployment) {
			d.GetComponentByName(plannerComponent).PodTemplate.Spec.Containers[0].Args[1] = "{"
		}},
		{"duplicate planner config", false, func(d *dynamov1beta1.DynamoGraphDeployment) {
			main := &d.GetComponentByName(plannerComponent).PodTemplate.Spec.Containers[0]
			main.Args = append(main.Args, "--config", "{}")
		}},
		{"missing planner", false, func(d *dynamov1beta1.DynamoGraphDeployment) {
			d.Spec.Components = slices.Delete(d.Spec.Components, 1, 2)
		}},
		{"missing worker", true, func(d *dynamov1beta1.DynamoGraphDeployment) {
			d.Spec.Components = slices.Delete(d.Spec.Components, 2, 3)
		}},
		{"missing worker main container", false, func(d *dynamov1beta1.DynamoGraphDeployment) {
			d.GetComponentByName(workerComponent).PodTemplate.Spec.Containers = nil
		}},
		{"missing worker template", false, func(d *dynamov1beta1.DynamoGraphDeployment) {
			d.GetComponentByName(workerComponent).PodTemplate = nil
		}},
		{"missing scaling adapter", false, func(d *dynamov1beta1.DynamoGraphDeployment) {
			d.GetComponentByName(workerComponent).ScalingAdapter = nil
		}},
		{"unexpected execution overrides", false, func(d *dynamov1beta1.DynamoGraphDeployment) {
			d.Spec.Env = []corev1.EnvVar{{Name: "DYN_NAMESPACE", Value: "other"}}
			d.Spec.Components = append(d.Spec.Components, dynamov1beta1.DynamoComponentDeploymentSharedSpec{
				ComponentName: "extra-worker", Replicas: new(int32(5)),
			})
			pod := d.GetComponentByName(workerComponent).PodTemplate
			pod.Spec.Containers = append(pod.Spec.Containers, corev1.Container{Name: "extra", Image: "extra:1"})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			live := desired.DeepCopy()
			live.UID = "live-uid"
			live.Generation = 7
			live.Finalizers = []string{"nvidia.com/finalizer"}
			live.Annotations["nvidia.com/dynamo-operator-origin-version"] = "1.8.0"
			live.GetComponentByName(workerComponent).Replicas = new(int32(4))
			live.Status.ObservedGeneration = 6
			expected := live.DeepCopy()
			if tc.missingWorker {
				expected.GetComponentByName(workerComponent).Replicas = new(rank.MinChains)
			}
			tc.change(live)
			changed, err := (Dynamo{}).ReconcileResource(live, desired, rank)
			if err != nil || !changed {
				t.Fatalf("repair: changed=%t, err=%v", changed, err)
			}
			if !equality.Semantic.DeepEqual(live, expected) {
				t.Fatal("repair did not restore the frozen execution configuration and preserve operational state")
			}
			if changed, err := (Dynamo{}).ReconcileResource(live, desired, rank); err != nil || changed {
				t.Fatalf("repeated repair must be a no-op: changed=%t, err=%v", changed, err)
			}
			if !equality.Semantic.DeepEqual(desired, desiredBefore) {
				t.Fatal("repair mutated desired resources")
			}
		})
	}
}

func TestDynamoSemanticNoOp(t *testing.T) {
	rank := testRank()
	resources, err := (Dynamo{}).Build(&plannerv1alpha1.ClusterPlan{UID: testPlanUID}, rank, testProfile())
	if err != nil {
		t.Fatal(err)
	}
	desired := resources[0].Object.(*dynamov1beta1.DynamoGraphDeployment)
	live := desired.DeepCopy()
	live.Annotations["nvidia.com/workload-provider"] = "grove"
	live.Spec.Restart = &dynamov1beta1.Restart{ID: "manual-restart"}
	live.GetComponentByName(workerComponent).Replicas = new(int32(7))
	live.GetComponentByName(workerComponent).PodTemplate.Spec.Containers[0].Resources.Requests[corev1.ResourceCPU] =
		resource.MustParse("1000m")
	config, err := json.MarshalIndent(plannerConfig(t, live), "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	live.GetComponentByName(plannerComponent).PodTemplate.Spec.Containers[0].Args[1] = string(config)
	slices.Reverse(live.Spec.Components)
	before := live.DeepCopy()
	if changed, err := (Dynamo{}).ReconcileResource(live, desired, rank); err != nil || changed {
		t.Fatalf("equivalent configuration must be a no-op: changed=%t, err=%v", changed, err)
	}
	if !equality.Semantic.DeepEqual(live, before) {
		t.Fatal("a semantic no-op mutated the live resource")
	}

	rank.MinChains, rank.MaxChains = 1, 2
	resources, err = (Dynamo{}).Build(&plannerv1alpha1.ClusterPlan{UID: testPlanUID}, rank, testProfile())
	if err != nil {
		t.Fatal(err)
	}
	if changed, err := (Dynamo{}).ReconcileResource(live, resources[0].Object, rank); err != nil || !changed {
		t.Fatalf("bounds update: changed=%t, err=%v", changed, err)
	}
	if *live.GetComponentByName(workerComponent).Replicas != 7 || live.Spec.Restart.ID != before.Spec.Restart.ID {
		t.Fatal("a bounds update overwrote operational state")
	}
	if config := plannerConfig(t, live); config["min_endpoint"] != float64(1) || config["max_gpu_budget"] != float64(16) {
		t.Fatalf("unexpected updated planner bounds: %v", config)
	}
}

func TestDynamoReadiness(t *testing.T) {
	for _, tc := range []struct {
		name               string
		observedGeneration int64
		condition          *metav1.Condition
		wantStatus         metav1.ConditionStatus
		wantReason         string
	}{
		{"no condition", 0, nil, metav1.ConditionUnknown, "WaitingForReadiness"},
		{"stale observation", 2, &metav1.Condition{
			Status: metav1.ConditionTrue, Reason: plannerv1alpha1.ConditionReady, ObservedGeneration: 3,
		}, metav1.ConditionUnknown, "WaitingForObservation"},
		{"stale condition", 3, &metav1.Condition{
			Status: metav1.ConditionTrue, Reason: plannerv1alpha1.ConditionReady, ObservedGeneration: 2,
		}, metav1.ConditionUnknown, "WaitingForObservation"},
		{"ready", 3, &metav1.Condition{
			Status: metav1.ConditionTrue, Reason: plannerv1alpha1.ConditionReady, ObservedGeneration: 3,
		}, metav1.ConditionTrue, plannerv1alpha1.ConditionReady},
		{"current failure before successful observation", 2, &metav1.Condition{
			Status: metav1.ConditionFalse, Reason: "InsufficientCapacity", Message: "No GPU capacity", ObservedGeneration: 3,
		}, metav1.ConditionFalse, "InsufficientCapacity"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dgd := &dynamov1beta1.DynamoGraphDeployment{
				Generation: 3,
				Status:     dynamov1beta1.DynamoGraphDeploymentStatus{ObservedGeneration: tc.observedGeneration},
			}
			if tc.condition != nil {
				dgd.Status.Conditions = []metav1.Condition{*tc.condition}
				dgd.Status.Conditions[0].Type = plannerv1alpha1.ConditionReady
			}
			condition := (Dynamo{}).Readiness([]Resource{{Key: "graph", Object: dgd}})
			if condition.Status != tc.wantStatus || condition.Reason != tc.wantReason {
				t.Fatalf("got %s/%s, want %s/%s", condition.Status, condition.Reason, tc.wantStatus, tc.wantReason)
			}
			if tc.condition != nil && condition.Reason == tc.condition.Reason && condition.Message != tc.condition.Message {
				t.Fatal("readiness lost the downstream diagnostic")
			}
		})
	}
}
