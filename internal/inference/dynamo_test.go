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
	"reflect"
	"strings"
	"testing"

	plannerv1alpha1 "github.com/Tandemn-Labs/cluster-operator/api/v1alpha1"
	dynamov1beta1 "github.com/ai-dynamo/dynamo/deploy/operator/api/v1beta1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/validation"
)

const testPlanUID = "plan-uid"

func testRank() plannerv1alpha1.RankSpec {
	return plannerv1alpha1.RankSpec{
		Type: "online", JobID: "job", RankID: "rank", PoolID: "ignored",
		NodeTypeID: "gpu-instance", Model: "Qwen/Qwen3-0.6B", MinChains: 3, MaxChains: 5,
		Parallelism: plannerv1alpha1.ParallelismSpec{TP: 4, PP: 2, SameNode: true},
		Executors: plannerv1alpha1.ExecutorSpec{
			Framework: "nvidia-dynamo", Engine: "vllm", EngineVersion: "0.33.0",
		},
	}
}

func testProfile() *plannerv1alpha1.InferenceProfileSpec {
	return &plannerv1alpha1.InferenceProfileSpec{
		Framework: "nvidia-dynamo", Engine: "vllm", EngineVersion: "0.33.0",
		Dynamo: &plannerv1alpha1.DynamoProfileSpec{
			RuntimeVersion: "1.7.0",
			Frontend:       plannerv1alpha1.DynamoComponentProfile{Image: "frontend:1.7.0"},
			Worker: plannerv1alpha1.DynamoComponentProfile{
				Image:        "worker:1.7.0",
				NodeSelector: map[string]string{"zone": "test-zone"},
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")},
				},
				Env: []corev1.EnvVar{{
					Name: "HF_TOKEN",
					ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
						Name: "model-access", Key: "token",
					}},
				}},
			},
		},
	}
}

func TestDynamoTopology(t *testing.T) {
	for _, tc := range []struct {
		name     string
		sameNode bool
		chains   int32
		gpus     int64
	}{
		{name: "single node TP and PP", sameNode: true, chains: 3, gpus: 8},
		{name: "multi node PP pods", sameNode: false, chains: 3, gpus: 4},
		{name: "scale to zero", sameNode: false, chains: 0, gpus: 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rank := testRank()
			rank.Parallelism.SameNode = tc.sameNode
			rank.MinChains = tc.chains
			profile := testProfile()
			before := profile.DeepCopy()
			plan := &plannerv1alpha1.ClusterPlan{UID: testPlanUID}
			object, err := (Dynamo{}).Build(plan, rank, profile)
			if err != nil {
				t.Fatal(err)
			}
			dgd := object.(*dynamov1beta1.DynamoGraphDeployment)
			worker := dgd.GetComponentByName(workerComponent)
			if *worker.Replicas != tc.chains || worker.ScalingAdapter != nil {
				t.Fatal("worker replicas must be min-chains without an external scaling adapter")
			}
			if tc.sameNode && worker.Multinode != nil {
				t.Fatal("single-node chains must omit multinode")
			}
			if !tc.sameNode && (worker.Multinode == nil || worker.Multinode.NodeCount != rank.Parallelism.PP) {
				t.Fatal("multi-node chains must use PP pods per replica, including the leader")
			}
			container := worker.PodTemplate.Spec.Containers[0]
			for _, resources := range []corev1.ResourceList{container.Resources.Requests, container.Resources.Limits} {
				gpus := resources[GPUResource]
				if gpus.Value() != tc.gpus {
					t.Fatalf("got %s GPUs per pod, want %d", gpus.String(), tc.gpus)
				}
			}
			if worker.PodTemplate.Spec.NodeSelector[InstanceTypeLabel] != rank.NodeTypeID ||
				worker.PodTemplate.Spec.NodeSelector["zone"] != "test-zone" {
				t.Fatal("worker placement must combine the plan's instance type with profile constraints")
			}
			if worker.PodTemplate.Labels[PlanUIDLabel] != testPlanUID ||
				worker.PodTemplate.Annotations[JobIDAnnotation] != rank.JobID {
				t.Fatal("workload identity must propagate to Pods")
			}
			frontend := dgd.GetComponentByName("frontend")
			frontendGPUs := frontend.PodTemplate.Spec.Containers[0].Resources.Limits[GPUResource]
			if *frontend.Replicas != 1 || frontendGPUs.Value() != 0 {
				t.Fatal("frontend must remain one CPU-only replica")
			}
			if !equality.Semantic.DeepEqual(profile, before) {
				t.Fatal("rendering mutated the profile snapshot")
			}
		})
	}
}

func TestDynamoArgumentBoundaries(t *testing.T) {
	rank := testRank()
	rank.Executors.EngineArgs = map[string]string{
		"max-model-len": "2048",
		"chat-template": "value with spaces; $(EXAMPLE)",
		"enforce-eager": "",
	}
	object, err := (Dynamo{}).Build(&plannerv1alpha1.ClusterPlan{}, rank, testProfile())
	if err != nil {
		t.Fatal(err)
	}
	container := object.(*dynamov1beta1.DynamoGraphDeployment).GetComponentByName(workerComponent).PodTemplate.Spec.Containers[0]
	if !reflect.DeepEqual(container.Command, []string{"python3", "-m", "dynamo.vllm"}) {
		t.Fatal("engine arguments must not be interpolated into a shell command")
	}
	want := []string{
		"--model", rank.Model, "--tensor-parallel-size", "4", "--pipeline-parallel-size", "2",
		"--chat-template=value with spaces; $(EXAMPLE)", "--enforce-eager", "--max-model-len=2048",
	}
	if !reflect.DeepEqual(container.Args, want) {
		t.Fatalf("argument boundaries/order: got %#v, want %#v", container.Args, want)
	}
}

func TestDynamoRejectsConflictingConfiguration(t *testing.T) {
	for _, key := range []string{
		"model", "tensor-parallel-size", "pipeline-parallel-size", "tp", "pp",
		"tensor_parallel_size", "--model", "data-parallel-size", "nnodes", "headless", "disaggregation-mode",
		"tensor-parallel-s", "pipeline-parallel-s",
	} {
		t.Run(key, func(t *testing.T) {
			rank := testRank()
			rank.Executors.EngineArgs = map[string]string{key: "2"}
			if _, err := (Dynamo{}).Build(&plannerv1alpha1.ClusterPlan{}, rank, testProfile()); err == nil {
				t.Fatalf("accepted reserved/malformed engine argument %q", key)
			}
		})
	}
	for _, tc := range []struct {
		name   string
		change func(*plannerv1alpha1.RankSpec, *plannerv1alpha1.InferenceProfileSpec)
	}{
		{"multinode PP one", func(r *plannerv1alpha1.RankSpec, _ *plannerv1alpha1.InferenceProfileSpec) {
			r.Parallelism.SameNode, r.Parallelism.PP = false, 1
		}},
		{"GPU override", func(_ *plannerv1alpha1.RankSpec, p *plannerv1alpha1.InferenceProfileSpec) {
			p.Dynamo.Worker.Resources.Requests[GPUResource] = resource.MustParse("1")
		}},
		{"instance override", func(_ *plannerv1alpha1.RankSpec, p *plannerv1alpha1.InferenceProfileSpec) {
			p.Dynamo.Worker.NodeSelector[InstanceTypeLabel] = "other-instance"
		}},
		{"wrong engine version", func(_ *plannerv1alpha1.RankSpec, p *plannerv1alpha1.InferenceProfileSpec) {
			p.EngineVersion = "0.34"
		}},
		{"reserved metadata", func(_ *plannerv1alpha1.RankSpec, p *plannerv1alpha1.InferenceProfileSpec) {
			p.ResourceMetadata.Labels = map[string]string{PlanUIDLabel: "other-plan"}
		}},
		{"reserved env", func(_ *plannerv1alpha1.RankSpec, p *plannerv1alpha1.InferenceProfileSpec) {
			p.Dynamo.Worker.Env = []corev1.EnvVar{{Name: "CUDA_VISIBLE_DEVICES", Value: "0"}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rank, profile := testRank(), testProfile()
			tc.change(&rank, profile)
			if _, err := (Dynamo{}).Build(&plannerv1alpha1.ClusterPlan{}, rank, profile); err == nil {
				t.Fatal("accepted conflicting configuration")
			}
		})
	}
}

func TestRankIdentity(t *testing.T) {
	plan := &plannerv1alpha1.ClusterPlan{UID: testPlanUID}
	rank := testRank()
	rank.JobID = strings.Repeat("job/with spaces.", 20)
	name, hash := ResourceName(plan, rank), ExecutionHash(rank)
	if len(name) > 63 || len(validation.IsDNS1123Label(name)) > 0 {
		t.Fatalf("invalid generated name %q", name)
	}
	plan.Spec.PlanID++
	rank.MinChains, rank.MaxChains, rank.PoolID = 0, 10, "another-pool"
	if ResourceName(plan, rank) != name || ExecutionHash(rank) != hash {
		t.Fatal("plan revisions, replica bounds and ignored pools must not change execution identity")
	}
	rank.Model = "another-model"
	if ExecutionHash(rank) == hash {
		t.Fatal("model changes must invalidate an existing execution identity")
	}
	rank.RankID = "another-rank"
	if ResourceName(plan, rank) == name {
		t.Fatal("different ranks must have distinct resource names")
	}
}
