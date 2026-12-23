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
	"cmp"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"

	plannerv1alpha1 "github.com/Tandemn-Labs/cluster-operator/api/v1alpha1"
	dynamov1beta1 "github.com/ai-dynamo/dynamo/deploy/operator/api/v1beta1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	DefaultDynamoProfile         = "default-dynamo-vllm"
	InstanceTypeLabel            = "node.kubernetes.io/instance-type"
	GPUResource                  = corev1.ResourceName("nvidia.com/gpu")
	workerComponent              = "worker"
	plannerComponent             = "planner"
	plannerConfigArgument        = "--config"
	pythonExecutable             = "python3"
	deploymentStrategyAnnotation = "nvidia.com/deployment-strategy"
)

var argumentName = regexp.MustCompile(`^[a-z][a-z0-9-]*$`)

// Dynamo implements aggregated vLLM serving using Dynamo's standard component templates.
type Dynamo struct{}

func (Dynamo) DefaultProfileName() string {
	return DefaultDynamoProfile
}

func (Dynamo) PodRequirements(rank plannerv1alpha1.RankSpec) ([]plannerv1alpha1.PodRequirement, error) {
	if rank.Parallelism.TP < 1 || rank.Parallelism.PP < 1 ||
		(!rank.Parallelism.SameNode && rank.Parallelism.PP == 1) {
		return nil, fmt.Errorf("invalid parallelism: tp and pp must be positive; same-node=false requires pp > 1")
	}
	count, gpus := int32(1), int64(rank.Parallelism.TP)
	if rank.Parallelism.SameNode {
		gpus *= int64(rank.Parallelism.PP)
	} else {
		count = rank.Parallelism.PP
	}
	if gpus > math.MaxUint32 {
		return nil, fmt.Errorf("per-pod GPU requirement exceeds uint32")
	}
	if count > 1024 {
		return nil, fmt.Errorf("a chain cannot exceed 1024 pods in the rank status object")
	}
	requirements := make([]plannerv1alpha1.PodRequirement, count)
	for i := range requirements {
		requirements[i] = plannerv1alpha1.PodRequirement{
			PoolID: rank.PoolID, NodeTypeID: rank.NodeTypeID, AcceleratorCount: uint32(gpus),
		}
	}
	return requirements, nil
}

func (Dynamo) Build(
	plan *plannerv1alpha1.ClusterPlan,
	rank plannerv1alpha1.RankSpec,
	profile *plannerv1alpha1.InferenceProfileSpec,
) ([]Resource, error) {
	if err := validateDynamo(rank, profile); err != nil {
		return nil, err
	}
	requirements, err := (Dynamo{}).PodRequirements(rank)
	if err != nil {
		return nil, err
	}
	args, err := workerArgs(rank)
	if err != nil {
		return nil, err
	}

	frontend := componentPod(plan, rank, profile.Dynamo.Frontend)
	frontend.Spec.Containers[0].Command = []string{pythonExecutable, "-m", "dynamo.frontend"}
	worker := componentPod(plan, rank, profile.Dynamo.Worker)
	worker.Spec.Containers[0].Command = []string{pythonExecutable, "-m", "dynamo.vllm"}
	worker.Spec.Containers[0].Args = args
	if worker.Spec.NodeSelector == nil {
		worker.Spec.NodeSelector = map[string]string{}
	}
	worker.Spec.NodeSelector[InstanceTypeLabel] = rank.NodeTypeID

	gpus := int64(requirements[0].AcceleratorCount)
	var multinode *dynamov1beta1.MultinodeSpec
	if len(requirements) > 1 {
		multinode = &dynamov1beta1.MultinodeSpec{NodeCount: int32(len(requirements))}
	}
	resources := &worker.Spec.Containers[0].Resources
	if resources.Requests == nil {
		resources.Requests = corev1.ResourceList{}
	}
	if resources.Limits == nil {
		resources.Limits = corev1.ResourceList{}
	}
	resources.Requests[GPUResource] = *resource.NewQuantity(gpus, resource.DecimalSI)
	resources.Limits[GPUResource] = *resource.NewQuantity(gpus, resource.DecimalSI)

	planner := componentPod(plan, rank, profile.Dynamo.Planner)
	// A Deployment rollout must stop the old planner before starting one with new bounds.
	planner.Annotations[deploymentStrategyAnnotation] = "Recreate"
	planner.Spec.Containers[0].Command = []string{pythonExecutable, "-m", "dynamo.planner"}
	planner.Spec.Containers[0].Args = []string{
		plannerConfigArgument, `{"environment":"kubernetes","backend":"vllm","mode":"agg","optimization_target":"throughput"}`,
	}

	metadata := identityMetadata(plan, rank, profile.ResourceMetadata)
	metadata.Name = ResourceName(plan, rank)
	dgd := &dynamov1beta1.DynamoGraphDeployment{
		APIVersion: "nvidia.com/v1beta1",
		Kind:       "DynamoGraphDeployment",
		ObjectMeta: metadata,
		Spec: dynamov1beta1.DynamoGraphDeploymentSpec{
			BackendFramework: "vllm",
			Components: []dynamov1beta1.DynamoComponentDeploymentSharedSpec{
				{
					ComponentName:          "frontend",
					ComponentType:          dynamov1beta1.ComponentTypeFrontend,
					RuntimeVersionOverride: profile.Dynamo.RuntimeVersion,
					Replicas:               new(int32(1)),
					PodTemplate:            frontend,
				},
				{
					ComponentName:          plannerComponent,
					ComponentType:          dynamov1beta1.ComponentTypePlanner,
					RuntimeVersionOverride: profile.Dynamo.RuntimeVersion,
					Replicas:               new(int32(1)),
					PodTemplate:            planner,
				},
				{
					ComponentName:          workerComponent,
					ComponentType:          dynamov1beta1.ComponentTypeWorker,
					RuntimeVersionOverride: profile.Dynamo.RuntimeVersion,
					Replicas:               new(rank.MinChains),
					ScalingAdapter:         &dynamov1beta1.ScalingAdapter{},
					Multinode:              multinode,
					PodTemplate:            worker,
				},
			},
		},
	}
	if _, err := (Dynamo{}).SetReplicas(dgd, rank); err != nil {
		return nil, err
	}
	return []Resource{{Key: "graph", Object: dgd}}, nil
}

// Returns true if changes are required
func (Dynamo) ReconcileResource(
	live, desired client.Object, _ plannerv1alpha1.RankSpec,
) (bool, error) {
	liveDGD := live.(*dynamov1beta1.DynamoGraphDeployment)
	desiredDGD := desired.(*dynamov1beta1.DynamoGraphDeployment).Spec.DeepCopy()
	// Restart requests and DGDSA replica targets are operational state, not rank execution intent.
	desiredDGD.Restart = liveDGD.Spec.Restart.DeepCopy()
	// This loop searches for the worker component in the desired DGD, and change its replicas to match live
	// Don't want replica differences to indicate execution drift
	for i := range desiredDGD.Components {
		component := &desiredDGD.Components[i]
		current := liveDGD.GetComponentByName(component.ComponentName)
		if current == nil {
			continue
		}
		if component.ComponentName == workerComponent {
			component.Replicas = current.Replicas
		}
	}

	actual, normalized := liveDGD.Spec.DeepCopy(), desiredDGD.DeepCopy()
	normalizeDynamoSpec(actual)
	normalizeDynamoSpec(normalized)
	if equality.Semantic.DeepEqual(actual, normalized) {
		return false, nil
	}
	liveDGD.Spec = *desiredDGD
	return true, nil
}

// Modifies the DGD spec in-place to prepare it for comparison
// Normalizes the component ordering and the JSON in the config field of the planner component
func normalizeDynamoSpec(spec *dynamov1beta1.DynamoGraphDeploymentSpec) {
	slices.SortFunc(spec.Components, func(a, b dynamov1beta1.DynamoComponentDeploymentSharedSpec) int {
		return cmp.Compare(a.ComponentName, b.ComponentName)
	})
	for i := range spec.Components {
		component := &spec.Components[i]

		// Only process planner component and podTemplate can't be nil
		if component.ComponentName != plannerComponent || component.PodTemplate == nil {
			continue
		}
		for j := range component.PodTemplate.Spec.Containers {
			container := &component.PodTemplate.Spec.Containers[j]
			// Only process the main container
			if container.Name != dynamov1beta1.MainContainerName {
				continue
			}
			index := slices.Index(container.Args, plannerConfigArgument)
			if index < 0 || index+1 >= len(container.Args) {
				continue
			}

			// Unmarshaling and marshaling the JSON back sorts the top-level keys
			var config map[string]json.RawMessage
			if err := json.Unmarshal([]byte(container.Args[index+1]), &config); err != nil || config == nil {
				continue
			}
			data, _ := json.Marshal(config)
			container.Args[index+1] = string(data)
		}
	}
}

func (Dynamo) SetReplicas(object client.Object, rank plannerv1alpha1.RankSpec) (bool, error) {
	if rank.MinChains < 1 || rank.MaxChains < rank.MinChains {
		return false, fmt.Errorf("Dynamo chain bounds must satisfy 1 <= min-chains <= max-chains")
	}
	if rank.Parallelism.TP < 1 || rank.Parallelism.PP < 1 {
		return false, fmt.Errorf("Dynamo tp and pp must be positive")
	}
	dgd := object.(*dynamov1beta1.DynamoGraphDeployment)
	if _, err := componentMainContainer(dgd, workerComponent); err != nil {
		return false, err
	}
	gpusPerChain := int64(rank.Parallelism.TP) * int64(rank.Parallelism.PP)
	// Dynamo's GPU ceiling counts TP * PP per chain in either node layout.
	// shortcut: extreme ranks can overflow int64, restore checks if such ranks become realistic.
	maxGPUs := gpusPerChain * int64(rank.MaxChains)

	planner, err := componentMainContainer(dgd, plannerComponent)
	if err != nil {
		return false, err
	}
	configIndex := slices.Index(planner.Args, plannerConfigArgument)
	if configIndex < 0 || configIndex+1 >= len(planner.Args) {
		return false, fmt.Errorf("DGD %s/%s planner must have an inline --config JSON argument", dgd.Namespace, dgd.Name)
	}
	if slices.Contains(planner.Args[configIndex+1:], plannerConfigArgument) {
		return false, fmt.Errorf("DGD %s/%s planner has duplicate --config arguments", dgd.Namespace, dgd.Name)
	}
	var config map[string]json.RawMessage
	if err := json.Unmarshal([]byte(planner.Args[configIndex+1]), &config); err != nil {
		return false, fmt.Errorf("DGD %s/%s has invalid planner config: %w", dgd.Namespace, dgd.Name, err)
	}
	if config == nil {
		return false, fmt.Errorf("DGD %s/%s planner config must be a JSON object", dgd.Namespace, dgd.Name)
	}
	minEndpoint := strconv.FormatInt(int64(rank.MinChains), 10)
	maxGPUBudget := strconv.FormatInt(maxGPUs, 10)
	if string(config["min_endpoint"]) == minEndpoint && string(config["max_gpu_budget"]) == maxGPUBudget {
		return false, nil
	}
	config["min_endpoint"] = json.RawMessage(minEndpoint)
	config["max_gpu_budget"] = json.RawMessage(maxGPUBudget)
	data, _ := json.Marshal(config)
	planner.Args[configIndex+1] = string(data)
	return true, nil
}

// Goes through the pod template spec for the named component, and returns the container that is "main"
// The "main" name is defined in Dynamo's API
func componentMainContainer(dgd *dynamov1beta1.DynamoGraphDeployment, name string) (*corev1.Container, error) {
	component := dgd.GetComponentByName(name)
	if component != nil && component.PodTemplate != nil {
		for i := range component.PodTemplate.Spec.Containers {
			container := &component.PodTemplate.Spec.Containers[i]
			if container.Name == dynamov1beta1.MainContainerName {
				return container, nil
			}
		}
	}
	return nil, fmt.Errorf("DGD %s/%s has no %s main container", dgd.Namespace, dgd.Name, name)
}

func (Dynamo) Readiness(resources []Resource) metav1.Condition {
	dgd := resources[0].Object.(*dynamov1beta1.DynamoGraphDeployment)
	for _, condition := range dgd.Status.Conditions {
		if condition.Type == plannerv1alpha1.ConditionReady {
			if condition.ObservedGeneration < dgd.Generation ||
				(condition.Status == metav1.ConditionTrue && dgd.Status.ObservedGeneration < dgd.Generation) {
				return metav1.Condition{
					Status: metav1.ConditionUnknown, Reason: "WaitingForObservation",
					Message: "Waiting for Dynamo to observe the current resource generation",
				}
			}
			return metav1.Condition{Status: condition.Status, Reason: condition.Reason, Message: condition.Message}
		}
	}
	return metav1.Condition{
		Status: metav1.ConditionUnknown, Reason: "WaitingForReadiness", Message: "Dynamo has not reported readiness",
	}
}

// Takes the DynamoComponentProfile of InferenceProfile and generates a PodTemplateSpec for that component
func componentPod(
	plan *plannerv1alpha1.ClusterPlan,
	rank plannerv1alpha1.RankSpec,
	settings plannerv1alpha1.DynamoComponentProfile,
) *corev1.PodTemplateSpec {
	p := settings.DeepCopy()
	return &corev1.PodTemplateSpec{
		ObjectMeta: identityMetadata(plan, rank, p.PodMetadata),
		Spec: corev1.PodSpec{
			NodeSelector:       p.NodeSelector,
			Tolerations:        p.Tolerations,
			ServiceAccountName: p.ServiceAccountName,
			RuntimeClassName:   p.RuntimeClassName,
			ImagePullSecrets:   p.ImagePullSecrets,
			Containers: []corev1.Container{{
				Name:      dynamov1beta1.MainContainerName,
				Image:     p.Image,
				Env:       p.Env,
				Resources: p.Resources,
			}},
		},
	}
}

func identityMetadata(
	plan *plannerv1alpha1.ClusterPlan,
	rank plannerv1alpha1.RankSpec,
	settings plannerv1alpha1.WorkloadMetadata,
) metav1.ObjectMeta {
	labels := maps.Clone(settings.Labels)
	if labels == nil {
		labels = map[string]string{}
	}
	labels[PlanUIDLabel] = string(plan.UID)
	annotations := maps.Clone(settings.Annotations)
	if annotations == nil {
		annotations = map[string]string{}
	}
	annotations[JobIDAnnotation] = rank.JobID
	annotations[RankAnnotation] = rank.RankID
	return metav1.ObjectMeta{Labels: labels, Annotations: annotations}
}

func workerArgs(rank plannerv1alpha1.RankSpec) ([]string, error) {
	args := []string{
		"--model", rank.Model,
		"--tensor-parallel-size", strconv.FormatInt(int64(rank.Parallelism.TP), 10),
		"--pipeline-parallel-size", strconv.FormatInt(int64(rank.Parallelism.PP), 10),
	}
	for _, key := range slices.Sorted(maps.Keys(rank.Executors.EngineArgs)) {
		if !argumentName.MatchString(key) {
			return nil, fmt.Errorf("engine argument %q must be a long flag name without '--'", key)
		}
		if reservedArgument(key) {
			return nil, fmt.Errorf("engine argument %q is controlled by the rank or Dynamo", key)
		}
		value := rank.Executors.EngineArgs[key]
		if value == "" {
			args = append(args, "--"+key)
		} else {
			args = append(args, "--"+key+"="+value)
		}
	}
	return args, nil
}

func reservedArgument(key string) bool {
	for _, flag := range []string{
		"model", "model-path", "tensor-parallel-size", "tp", "pipeline-parallel-size", "pp",
		"data-parallel-size", "dp", "data-parallel-size-local", "dpl", "data-parallel-backend", "dpb",
		"distributed-executor-backend", "nnodes", "node-rank", "master-addr", "master-port", "headless",
		"disaggregation-mode", "kv-transfer-config", "is-prefill-worker", "is-decode-worker",
		"enable-elastic-ep",
	} {
		// Protect owned arguments even when an engine accepts abbreviated long flags.
		if strings.HasPrefix(flag, key) {
			return true
		}
	}
	return strings.HasPrefix(key, "data-parallel-")
}

func validateDynamo(rank plannerv1alpha1.RankSpec, profile *plannerv1alpha1.InferenceProfileSpec) error {
	if _, err := ForRank(rank); err != nil {
		return err
	}
	if rank.Parallelism.TP < 1 || rank.Parallelism.PP < 1 ||
		(!rank.Parallelism.SameNode && rank.Parallelism.PP == 1) {
		return fmt.Errorf("invalid parallelism: tp and pp must be positive; same-node=false requires pp > 1")
	}
	if rank.Model == "" || rank.NodeTypeID == "" || len(validation.IsValidLabelValue(rank.NodeTypeID)) > 0 {
		return fmt.Errorf("model must be nonempty and node-type-id must be a valid, nonempty label value")
	}
	if !MatchesExecutor(*profile, rank.Executors) || profile.Dynamo == nil {
		return fmt.Errorf("profile must match the rank's framework, engine and engine-version and contain dynamo settings")
	}
	if err := validateMetadata(profile.ResourceMetadata); err != nil {
		return err
	}
	for _, settings := range []plannerv1alpha1.DynamoComponentProfile{
		profile.Dynamo.Frontend, profile.Dynamo.Planner, profile.Dynamo.Worker,
	} {
		if err := validateComponent(settings); err != nil {
			return err
		}
	}
	if instance, ok := profile.Dynamo.Worker.NodeSelector[InstanceTypeLabel]; ok && instance != rank.NodeTypeID {
		return fmt.Errorf("profile instance-type selector %q conflicts with node-type-id %q", instance, rank.NodeTypeID)
	}
	if profile.Dynamo.Planner.ServiceAccountName != "" {
		return fmt.Errorf("planner service-account-name must be empty; Dynamo manages its service account and RBAC")
	}
	if strategy := profile.Dynamo.Planner.PodMetadata.Annotations[deploymentStrategyAnnotation]; strategy != "" && strategy != "Recreate" {
		return fmt.Errorf("planner deployment strategy must be Recreate")
	}
	return nil
}

func validateComponent(settings plannerv1alpha1.DynamoComponentProfile) error {
	if settings.Image == "" {
		return fmt.Errorf("component image must be nonempty")
	}
	if err := validateMetadata(settings.PodMetadata); err != nil {
		return err
	}
	if err := validateLabels(settings.NodeSelector); err != nil {
		return fmt.Errorf("node-selector: %w", err)
	}
	for _, values := range []corev1.ResourceList{settings.Resources.Requests, settings.Resources.Limits} {
		for key, value := range values {
			if key != corev1.ResourceCPU && key != corev1.ResourceMemory && key != corev1.ResourceEphemeralStorage {
				return fmt.Errorf("profile resource %q is unsupported; GPU allocation is controlled by the rank", key)
			}
			if value.Sign() < 0 {
				return fmt.Errorf("profile resource %q must be nonnegative", key)
			}
		}
	}
	if len(settings.Resources.Claims) != 0 {
		return fmt.Errorf("resource claims are unsupported; workers use the NVIDIA Device Plugin")
	}
	for key, request := range settings.Resources.Requests {
		if limit, ok := settings.Resources.Limits[key]; ok && request.Cmp(limit) > 0 {
			return fmt.Errorf("profile request for %q exceeds its limit", key)
		}
	}
	for _, env := range settings.Env {
		switch env.Name {
		case "DYN_NAMESPACE", "DYN_COMPONENT", "DYNAMO_NAMESPACE", "DYNAMO_RANK", "DYNAMO_LEADER_ADDRESS",
			"DYN_PARENT_DGD_K8S_NAME", "DYN_PARENT_DGD_K8S_NAMESPACE", "POD_NAME", "POD_NAMESPACE", "POD_UID",
			"CUDA_VISIBLE_DEVICES", "NVIDIA_VISIBLE_DEVICES":
			return fmt.Errorf("environment variable %q is controlled by Dynamo or the device plugin", env.Name)
		}
	}
	return nil
}

func validateMetadata(metadata plannerv1alpha1.WorkloadMetadata) error {
	if err := validateLabels(metadata.Labels); err != nil {
		return err
	}
	for key := range metadata.Annotations {
		if len(validation.IsQualifiedName(key)) > 0 {
			return fmt.Errorf("invalid annotation key %q", key)
		}
	}
	for _, values := range []map[string]string{metadata.Labels, metadata.Annotations} {
		for key := range values {
			if strings.HasPrefix(key, "planner.tandemn.com/") {
				return fmt.Errorf("metadata key %q is reserved for the operator", key)
			}
		}
	}
	return nil
}

func validateLabels(labels map[string]string) error {
	for key, value := range labels {
		if len(validation.IsQualifiedName(key)) > 0 || len(validation.IsValidLabelValue(value)) > 0 {
			return fmt.Errorf("invalid label %q=%q", key, value)
		}
	}
	return nil
}
