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
	"reflect"
	"slices"
	"strings"
	"testing"

	plannerv1alpha1 "github.com/Tandemn-Labs/cluster-operator/api/v1alpha1"
	"github.com/Tandemn-Labs/cluster-operator/internal/kube"
	dynamov1beta1 "github.com/ai-dynamo/dynamo/deploy/operator/api/v1beta1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/validation"
)

const (
	testPlanUID = "plan-uid"
	testEngine  = "vllm"
)

func testRank() plannerv1alpha1.RankSpec {
	return plannerv1alpha1.RankSpec{
		Type: "online", JobID: "job", RankID: "rank", PoolID: "pool",
		NodeTypeID: "gpu-instance", Model: "Qwen/Qwen3-0.6B", MinChains: 3, MaxChains: 5,
		Parallelism: plannerv1alpha1.ParallelismSpec{TP: 4, PP: 2, SameNode: true},
		Executors: plannerv1alpha1.ExecutorSpec{
			Framework: "nvidia-dynamo", Engine: testEngine, EngineVersion: "0.33.0",
		},
	}
}

func testProfile() *plannerv1alpha1.InferenceProfileSpec {
	return &plannerv1alpha1.InferenceProfileSpec{
		Framework: "nvidia-dynamo", Engine: testEngine, EngineVersion: "0.33.0",
		Dynamo: &plannerv1alpha1.DynamoProfileSpec{
			RuntimeVersion: "1.7.0",
			Frontend:       plannerv1alpha1.DynamoComponentProfile{Image: "frontend:1.7.0"},
			Planner: plannerv1alpha1.DynamoComponentProfile{
				Image: "planner:1.7.0",
				Env:   []corev1.EnvVar{{Name: "PROMETHEUS_ENDPOINT", Value: "http://metrics:9090"}},
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m")},
				},
			},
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
		name      string
		sameNode  bool
		minChains int32
		maxChains int32
		gpus      int64
		budget    float64
	}{
		{name: "single node TP and PP", sameNode: true, minChains: 3, maxChains: 5, gpus: 8, budget: 40},
		{name: "multi node PP pods", sameNode: false, minChains: 2, maxChains: 4, gpus: 4, budget: 32},
		{name: "fixed chain count", sameNode: true, minChains: 1, maxChains: 1, gpus: 8, budget: 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rank := testRank()
			rank.Parallelism.SameNode = tc.sameNode
			rank.MinChains, rank.MaxChains = tc.minChains, tc.maxChains
			profile := testProfile()
			before := profile.DeepCopy()
			plan := &plannerv1alpha1.ClusterPlan{UID: testPlanUID}
			object, err := (Dynamo{}).Build(plan, rank, profile)
			if err != nil {
				t.Fatal(err)
			}
			if len(object) != 1 || object[0].Key != "graph" {
				t.Fatal("expected one graph resource")
			}
			dgd := object[0].Object.(*dynamov1beta1.DynamoGraphDeployment)
			if len(dgd.Spec.Components) != 3 {
				t.Fatal("expected frontend, planner and worker components")
			}
			worker := dgd.GetComponentByName(workerComponent)
			requirements, err := (Dynamo{}).PodRequirements(rank)
			if err != nil {
				t.Fatal(err)
			}
			wantPods := 1
			if !tc.sameNode {
				wantPods = int(rank.Parallelism.PP)
			}
			if len(requirements) != wantPods {
				t.Fatal("pod requirements must match the rendered chain topology")
			}
			for _, requirement := range requirements {
				if requirement.AcceleratorCount != uint32(tc.gpus) ||
					requirement.PoolID != rank.PoolID || requirement.NodeTypeID != rank.NodeTypeID {
					t.Fatalf("requirements must match the source and rendering: %v", requirements)
				}
			}
			if *worker.Replicas != tc.minChains || worker.ScalingAdapter == nil {
				t.Fatal("worker replicas must start at min-chains with Dynamo's scaling adapter enabled")
			}
			if tc.sameNode && worker.Multinode != nil {
				t.Fatal("single-node chains must omit multinode")
			}
			if !tc.sameNode && (worker.Multinode == nil || worker.Multinode.NodeCount != rank.Parallelism.PP) {
				t.Fatal("multi-node chains must use PP pods per replica, including the leader")
			}
			container := worker.PodTemplate.Spec.Containers[0]
			for _, resources := range []corev1.ResourceList{container.Resources.Requests, container.Resources.Limits} {
				gpus := resources[kube.NVIDIAGPUResource]
				if gpus.Value() != tc.gpus {
					t.Fatalf("got %s GPUs per pod, want %d", gpus.String(), tc.gpus)
				}
			}
			if worker.PodTemplate.Spec.NodeSelector[corev1.LabelInstanceTypeStable] != rank.NodeTypeID ||
				worker.PodTemplate.Spec.NodeSelector["zone"] != "test-zone" {
				t.Fatal("worker placement must combine the plan's instance type with profile constraints")
			}
			if worker.PodTemplate.Labels[PlanUIDLabel] != testPlanUID ||
				worker.PodTemplate.Annotations[JobIDAnnotation] != rank.JobID {
				t.Fatal("workload identity must propagate to Pods")
			}
			frontend := dgd.GetComponentByName("frontend")
			frontendGPUs := frontend.PodTemplate.Spec.Containers[0].Resources.Limits[kube.NVIDIAGPUResource]
			if *frontend.Replicas != 1 || frontendGPUs.Value() != 0 {
				t.Fatal("frontend must remain one CPU-only replica")
			}
			wantConfig := map[string]any{
				"environment": "kubernetes", "backend": testEngine, "mode": "agg", "optimization_target": "throughput",
				"min_endpoint": float64(tc.minChains), "max_gpu_budget": tc.budget,
			}
			if got := plannerConfig(t, dgd); !reflect.DeepEqual(got, wantConfig) {
				t.Fatalf("planner config: got %#v, want %#v", got, wantConfig)
			}
			if !equality.Semantic.DeepEqual(profile, before) {
				t.Fatal("rendering mutated the profile snapshot")
			}
		})
	}
}

func TestDynamoPlanner(t *testing.T) {
	profile := testProfile()
	object, err := (Dynamo{}).Build(&plannerv1alpha1.ClusterPlan{UID: testPlanUID}, testRank(), profile)
	if err != nil {
		t.Fatal(err)
	}
	planner := object[0].Object.(*dynamov1beta1.DynamoGraphDeployment).GetComponentByName(plannerComponent)
	container := planner.PodTemplate.Spec.Containers[0]
	gpus := container.Resources.Limits[kube.NVIDIAGPUResource]
	if planner.ComponentType != dynamov1beta1.ComponentTypePlanner || *planner.Replicas != 1 || gpus.Value() != 0 {
		t.Fatal("planner must be one CPU-only planner component")
	}
	if planner.RuntimeVersionOverride != profile.Dynamo.RuntimeVersion ||
		container.Image != profile.Dynamo.Planner.Image ||
		!equality.Semantic.DeepEqual(container.Resources, profile.Dynamo.Planner.Resources) ||
		!reflect.DeepEqual(container.Env, profile.Dynamo.Planner.Env) {
		t.Fatal("planner must use its own profile settings")
	}
	if !reflect.DeepEqual(container.Command, []string{"python3", "-m", "dynamo.planner"}) ||
		len(container.Args) != 2 || container.Args[0] != "--config" {
		t.Fatal("planner must receive inline configuration without shell interpolation")
	}
	if planner.PodTemplate.Annotations[deploymentStrategyAnnotation] != "Recreate" ||
		planner.PodTemplate.Spec.ServiceAccountName != "" ||
		planner.PodTemplate.Labels[PlanUIDLabel] != testPlanUID {
		t.Fatal("planner must use Recreate updates, Dynamo's service account and the rank's identity")
	}
}

func TestDynamoPlannerConfigArgument(t *testing.T) {
	for _, tc := range []struct {
		name   string
		before []string
		after  []string
	}{
		{"config only", nil, nil},
		{"arguments before config", []string{"--extra-before", "before value"}, nil},
		{"arguments after config", nil, []string{"--extra-after", "after value"}},
		{"arguments around config", []string{"--extra-before", "before value"}, []string{"--extra-after", "after value"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rank := testRank()
			object, err := (Dynamo{}).Build(&plannerv1alpha1.ClusterPlan{}, rank, testProfile())
			if err != nil {
				t.Fatal(err)
			}
			dgd := object[0].Object.(*dynamov1beta1.DynamoGraphDeployment)
			planner := &dgd.GetComponentByName(plannerComponent).PodTemplate.Spec.Containers[0]
			wantConfig := plannerConfig(t, dgd)
			planner.Args = append(slices.Clone(tc.before), planner.Args...)
			planner.Args = append(planner.Args, tc.after...)
			configIndex := len(tc.before) + 1
			before := dgd.DeepCopy()

			rank.MinChains, rank.MaxChains = 2, 4
			changed, err := (Dynamo{}).SetReplicas(dgd, rank)
			if err != nil || !changed {
				t.Fatalf("bounds update: changed=%t, err=%v", changed, err)
			}
			wantConfig["min_endpoint"] = float64(2)
			wantConfig["max_gpu_budget"] = float64(32)
			if got := plannerConfig(t, dgd); !reflect.DeepEqual(got, wantConfig) {
				t.Fatalf("planner config: got %#v, want %#v", got, wantConfig)
			}
			before.GetComponentByName(plannerComponent).PodTemplate.Spec.Containers[0].Args[configIndex] =
				planner.Args[configIndex]
			if !equality.Semantic.DeepEqual(dgd, before) {
				t.Fatal("bounds updates must change only the config argument")
			}
			before = dgd.DeepCopy()
			if changed, err := (Dynamo{}).SetReplicas(dgd, rank); err != nil || changed {
				t.Fatalf("repeated bounds must be a no-op: changed=%t, err=%v", changed, err)
			}
			if !equality.Semantic.DeepEqual(dgd, before) {
				t.Fatal("repeated bounds mutated the DGD")
			}
		})
	}
}

func TestDynamoChainBounds(t *testing.T) {
	for _, layout := range []struct {
		name     string
		sameNode bool
		gpuLimit string
	}{
		{"single node", true, ""},
		{"multi node", false, ""},
		{"single node with worker drift", true, "1"},
		{"multi node with worker drift", false, "1.5"},
	} {
		t.Run(layout.name, func(t *testing.T) {
			rank := testRank()
			rank.Parallelism.SameNode = layout.sameNode
			object, err := (Dynamo{}).Build(&plannerv1alpha1.ClusterPlan{}, rank, testProfile())
			if err != nil {
				t.Fatal(err)
			}
			dgd := object[0].Object.(*dynamov1beta1.DynamoGraphDeployment)
			worker := dgd.GetComponentByName(workerComponent)
			worker.Replicas = new(int32(4))
			if layout.gpuLimit != "" {
				worker.Multinode = &dynamov1beta1.MultinodeSpec{NodeCount: 3}
				container := &worker.PodTemplate.Spec.Containers[0]
				container.Resources.Requests[kube.NVIDIAGPUResource] = resource.MustParse(layout.gpuLimit)
				container.Resources.Limits[kube.NVIDIAGPUResource] = resource.MustParse(layout.gpuLimit)
				workerRank := rank
				workerRank.Parallelism.TP, workerRank.Parallelism.PP = 1, 3
				container.Args, err = workerArgs(workerRank)
				if err != nil {
					t.Fatal(err)
				}
			}
			for _, name := range []string{workerComponent, plannerComponent} {
				pod := dgd.GetComponentByName(name).PodTemplate
				pod.Spec.Containers = append([]corev1.Container{{Name: "sidecar", Image: "sidecar:1.0"}}, pod.Spec.Containers...)
			}
			planner := &dgd.GetComponentByName(plannerComponent).PodTemplate.Spec.Containers[1]
			wantConfig := plannerConfig(t, dgd)
			wantConfig["load_adjustment_interval_seconds"] = float64(7)
			data, err := json.MarshalIndent(wantConfig, "", "  ")
			if err != nil {
				t.Fatal(err)
			}
			planner.Args[1] = string(data)

			for _, tc := range []struct {
				name      string
				minChains int32
				maxChains int32
				budget    float64
				changed   bool
			}{
				{"unchanged", 3, 5, 40, false},
				{"minimum only", 4, 5, 40, true},
				{"maximum only", 4, 7, 56, true},
				{"fixed count below current replicas", 2, 2, 16, true},
				{"lower minimum", 1, 2, 16, true},
			} {
				t.Run(tc.name, func(t *testing.T) {
					rank.MinChains, rank.MaxChains = tc.minChains, tc.maxChains
					before := dgd.DeepCopy()
					changed, err := (Dynamo{}).SetReplicas(dgd, rank)
					if err != nil || changed != tc.changed {
						t.Fatalf("SetReplicas: changed=%t, err=%v", changed, err)
					}
					wantConfig["min_endpoint"] = float64(tc.minChains)
					wantConfig["max_gpu_budget"] = tc.budget
					if got := plannerConfig(t, dgd); !reflect.DeepEqual(got, wantConfig) {
						t.Fatalf("planner config: got %#v, want %#v", got, wantConfig)
					}
					if tc.changed {
						before.GetComponentByName(plannerComponent).PodTemplate.Spec.Containers[1].Args[1] = planner.Args[1]
					}
					if !equality.Semantic.DeepEqual(dgd, before) {
						t.Fatal("bounds updates must preserve worker replicas and all other configuration")
					}
					before = dgd.DeepCopy()
					if changed, err := (Dynamo{}).SetReplicas(dgd, rank); err != nil || changed {
						t.Fatalf("repeated bounds must be a no-op: changed=%t, err=%v", changed, err)
					}
					if !equality.Semantic.DeepEqual(dgd, before) {
						t.Fatal("repeated bounds mutated the DGD")
					}
				})
			}
		})
	}
}

func TestDynamoRejectsInvalidBoundsUpdates(t *testing.T) {
	object, err := (Dynamo{}).Build(&plannerv1alpha1.ClusterPlan{}, testRank(), testProfile())
	if err != nil {
		t.Fatal(err)
	}
	valid := object[0].Object.(*dynamov1beta1.DynamoGraphDeployment)
	for _, bounds := range [][2]int32{{0, 5}, {-1, 5}, {3, 2}, {0, 0}} {
		rank := testRank()
		rank.MinChains, rank.MaxChains = bounds[0], bounds[1]
		before := valid.DeepCopy()
		if changed, err := (Dynamo{}).SetReplicas(valid, rank); err == nil || changed {
			t.Fatalf("accepted invalid bounds %v: changed=%t, err=%v", bounds, changed, err)
		}
		if !equality.Semantic.DeepEqual(valid, before) {
			t.Fatal("invalid bounds mutated the DGD")
		}
	}
	for _, parallelism := range [][2]int32{{0, 2}, {-1, 2}, {4, 0}, {4, -1}} {
		rank := testRank()
		rank.Parallelism.TP, rank.Parallelism.PP = parallelism[0], parallelism[1]
		before := valid.DeepCopy()
		if changed, err := (Dynamo{}).SetReplicas(valid, rank); err == nil || changed {
			t.Fatalf("accepted invalid GPU budget inputs %v: changed=%t, err=%v", parallelism, changed, err)
		}
		if !equality.Semantic.DeepEqual(valid, before) {
			t.Fatal("invalid GPU budget inputs mutated the DGD")
		}
	}
	for _, tc := range []struct {
		name   string
		change func(*dynamov1beta1.DynamoGraphDeployment)
	}{
		{"missing worker", func(d *dynamov1beta1.DynamoGraphDeployment) {
			d.GetComponentByName(workerComponent).ComponentName = "another-worker"
		}},
		{"missing planner", func(d *dynamov1beta1.DynamoGraphDeployment) {
			d.GetComponentByName(plannerComponent).ComponentName = "another-planner"
		}},
		{"missing planner template", func(d *dynamov1beta1.DynamoGraphDeployment) {
			d.GetComponentByName(plannerComponent).PodTemplate = nil
		}},
		{"missing main container", func(d *dynamov1beta1.DynamoGraphDeployment) {
			d.GetComponentByName(plannerComponent).PodTemplate.Spec.Containers[0].Name = "different-container"
		}},
		{"empty planner args", func(d *dynamov1beta1.DynamoGraphDeployment) {
			d.GetComponentByName(plannerComponent).PodTemplate.Spec.Containers[0].Args = nil
		}},
		{"missing config flag", func(d *dynamov1beta1.DynamoGraphDeployment) {
			d.GetComponentByName(plannerComponent).PodTemplate.Spec.Containers[0].Args = []string{"--extra", "value"}
		}},
		{"missing config", func(d *dynamov1beta1.DynamoGraphDeployment) {
			d.GetComponentByName(plannerComponent).PodTemplate.Spec.Containers[0].Args = []string{"--config"}
		}},
		{"missing config value after extra arguments", func(d *dynamov1beta1.DynamoGraphDeployment) {
			d.GetComponentByName(plannerComponent).PodTemplate.Spec.Containers[0].Args =
				[]string{"--extra", "value", plannerConfigArgument}
		}},
		{"duplicate config flags", func(d *dynamov1beta1.DynamoGraphDeployment) {
			planner := &d.GetComponentByName(plannerComponent).PodTemplate.Spec.Containers[0]
			planner.Args = append(planner.Args, planner.Args...)
		}},
		{"duplicate config flag without a value", func(d *dynamov1beta1.DynamoGraphDeployment) {
			planner := &d.GetComponentByName(plannerComponent).PodTemplate.Spec.Containers[0]
			planner.Args = append(planner.Args, plannerConfigArgument)
		}},
		{"invalid config", func(d *dynamov1beta1.DynamoGraphDeployment) {
			d.GetComponentByName(plannerComponent).PodTemplate.Spec.Containers[0].Args[1] = "{"
		}},
		{"invalid config after extra arguments", func(d *dynamov1beta1.DynamoGraphDeployment) {
			d.GetComponentByName(plannerComponent).PodTemplate.Spec.Containers[0].Args =
				[]string{"--unrelated", "{}", plannerConfigArgument, "{"}
		}},
		{"null config", func(d *dynamov1beta1.DynamoGraphDeployment) {
			d.GetComponentByName(plannerComponent).PodTemplate.Spec.Containers[0].Args[1] = "null"
		}},
		{"array config", func(d *dynamov1beta1.DynamoGraphDeployment) {
			d.GetComponentByName(plannerComponent).PodTemplate.Spec.Containers[0].Args[1] = "[]"
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dgd := valid.DeepCopy()
			tc.change(dgd)
			before := dgd.DeepCopy()
			rank := testRank()
			rank.MinChains, rank.MaxChains = 2, 4
			if changed, err := (Dynamo{}).SetReplicas(dgd, rank); err == nil || changed {
				t.Fatalf("accepted invalid DGD: changed=%t, err=%v", changed, err)
			}
			if !equality.Semantic.DeepEqual(dgd, before) {
				t.Fatal("failed bounds update mutated the DGD")
			}
		})
	}
}

func plannerConfig(t *testing.T, dgd *dynamov1beta1.DynamoGraphDeployment) map[string]any {
	t.Helper()
	container, err := componentMainContainer(dgd, plannerComponent)
	if err != nil {
		t.Fatal(err)
	}
	configIndex := slices.Index(container.Args, plannerConfigArgument)
	if configIndex < 0 || configIndex+1 >= len(container.Args) {
		t.Fatal("planner must have an inline --config JSON argument")
	}
	var config map[string]any
	if err := json.Unmarshal([]byte(container.Args[configIndex+1]), &config); err != nil {
		t.Fatal(err)
	}
	return config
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
	container := object[0].Object.(*dynamov1beta1.DynamoGraphDeployment).GetComponentByName(workerComponent).PodTemplate.Spec.Containers[0]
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
		{"zero chain minimum", func(r *plannerv1alpha1.RankSpec, _ *plannerv1alpha1.InferenceProfileSpec) {
			r.MinChains = 0
		}},
		{"reversed chain bounds", func(r *plannerv1alpha1.RankSpec, _ *plannerv1alpha1.InferenceProfileSpec) {
			r.MinChains = r.MaxChains + 1
		}},
		{"missing planner image", func(_ *plannerv1alpha1.RankSpec, p *plannerv1alpha1.InferenceProfileSpec) {
			p.Dynamo.Planner.Image = ""
		}},
		{"planner service account override", func(_ *plannerv1alpha1.RankSpec, p *plannerv1alpha1.InferenceProfileSpec) {
			p.Dynamo.Planner.ServiceAccountName = "custom"
		}},
		{"planner rollout override", func(_ *plannerv1alpha1.RankSpec, p *plannerv1alpha1.InferenceProfileSpec) {
			p.Dynamo.Planner.PodMetadata.Annotations = map[string]string{deploymentStrategyAnnotation: "RollingUpdate"}
		}},
		{"GPU override", func(_ *plannerv1alpha1.RankSpec, p *plannerv1alpha1.InferenceProfileSpec) {
			p.Dynamo.Worker.Resources.Requests[kube.NVIDIAGPUResource] = resource.MustParse("1")
		}},
		{"instance override", func(_ *plannerv1alpha1.RankSpec, p *plannerv1alpha1.InferenceProfileSpec) {
			p.Dynamo.Worker.NodeSelector[corev1.LabelInstanceTypeStable] = "other-instance"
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
		{"planner parent DGD override", func(_ *plannerv1alpha1.RankSpec, p *plannerv1alpha1.InferenceProfileSpec) {
			p.Dynamo.Planner.Env = []corev1.EnvVar{{Name: "DYN_PARENT_DGD_K8S_NAME", Value: "another-dgd"}}
		}},
		{"planner namespace override", func(_ *plannerv1alpha1.RankSpec, p *plannerv1alpha1.InferenceProfileSpec) {
			p.Dynamo.Planner.Env = []corev1.EnvVar{{Name: "DYN_PARENT_DGD_K8S_NAMESPACE", Value: "another-namespace"}}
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
	rank.MinChains, rank.MaxChains = 0, 10
	if ResourceName(plan, rank) != name || ExecutionHash(rank) != hash {
		t.Fatal("plan revisions and chain bounds must not change execution identity")
	}
	poolID := rank.PoolID
	rank.PoolID = "another-pool"
	if ExecutionHash(rank) == hash {
		t.Fatal("pool changes must invalidate an existing execution identity")
	}
	rank.PoolID = poolID
	rank.Model = "another-model"
	if ExecutionHash(rank) == hash {
		t.Fatal("model changes must invalidate an existing execution identity")
	}
	rank.RankID = "another-rank"
	if ResourceName(plan, rank) == name {
		t.Fatal("different ranks must have distinct resource names")
	}
}
