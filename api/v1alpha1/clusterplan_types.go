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

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

const (
	ConditionApplied = "Applied"
	ConditionReady   = "Ready"
)

// ClusterPlanSpec defines the desired state of ClusterPlan.
type ClusterPlanSpec struct {
	// +kubebuilder:validation:Minimum=0
	// +required
	PlanID int64 `json:"plan-id"`

	// +kubebuilder:validation:MinLength=1
	// +required
	ClusterID string `json:"cluster-id"`

	// Rank IDs are job-local, so both IDs identify a rank.
	// +listType=map
	// +listMapKey=job-id
	// +listMapKey=rank-id
	// +required
	Ranks []RankSpec `json:"ranks"`
}

// RankSpec describes a job's placement and execution configuration.
// +kubebuilder:validation:XValidation:rule="self.max__dash__chains >= self.min__dash__chains",message="max-chains must be greater than or equal to min-chains"
type RankSpec struct {
	// +kubebuilder:validation:Enum=online;batch
	// +required
	Type string `json:"type"`

	// +kubebuilder:validation:MinLength=1
	// +required
	JobID string `json:"job-id"`

	// +kubebuilder:validation:MinLength=1
	// +required
	RankID string `json:"rank-id"`

	// +kubebuilder:validation:MinLength=1
	// +required
	PoolID string `json:"pool-id"`

	// +kubebuilder:validation:MinLength=1
	// +required
	NodeTypeID string `json:"node-type-id"`

	// +kubebuilder:validation:MinLength=1
	// +required
	Model string `json:"model"`

	// A chain is one complete replica with the configured parallelism.
	// Online jobs use these bounds for autoscaling; batch jobs set both to the fixed chain count.
	// +kubebuilder:validation:Minimum=0
	// +required
	MinChains int32 `json:"min-chains"`

	// +kubebuilder:validation:Minimum=0
	// +required
	MaxChains int32 `json:"max-chains"`

	// +required
	Parallelism ParallelismSpec `json:"parallelism"`

	// +required
	Executors ExecutorSpec `json:"executors"`
}

// ParallelismSpec configures tensor and pipeline parallelism within each chain.
// +kubebuilder:validation:XValidation:rule="self.same__dash__node || self.pp > 1",message="same-node=false requires pp greater than 1"
type ParallelismSpec struct {
	// +kubebuilder:validation:Minimum=1
	// +required
	TP int32 `json:"tp"`

	// +kubebuilder:validation:Minimum=1
	// +required
	PP int32 `json:"pp"`

	// Flag to indicate if the TP x PP chain needs to be on the same machine
	// +required
	SameNode bool `json:"same-node"`
}

// ExecutorSpec selects the inference engine and optional serving framework.
type ExecutorSpec struct {
	// +kubebuilder:validation:MinLength=1
	// +required
	Engine string `json:"engine"`

	// +kubebuilder:validation:MinLength=1
	// +required
	EngineVersion string `json:"engine-version"`

	// Omit framework for direct engine execution.
	// +kubebuilder:validation:MinLength=1
	// +optional
	Framework string `json:"framework,omitempty"`

	// Argument keys are long flag names without "--". Empty values represent bare flags.
	// Argument values must be strings, matching resource-map engine parameters.
	// +optional
	EngineArgs map[string]string `json:"engine-args,omitempty"`
}

// ClusterPlanStatus defines the observed state of ClusterPlan.
type ClusterPlanStatus struct {
	// +optional
	ObservedGeneration int64 `json:"observed-generation,omitempty"`

	// Ranks records desired ranks and retains removed ranks until their resources are deleted.
	// +listType=map
	// +listMapKey=job-id
	// +listMapKey=rank-id
	// +optional
	Ranks []RankStatus `json:"ranks,omitempty"`

	// Conditions distinguish Applied (resources accepted) from Ready (all ranks ready and cleanup complete).
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// RankStatus combines a rank's frozen execution resolution with its latest reconciliation outcome.
type RankStatus struct {
	// +required
	JobID string `json:"job-id"`
	// +required
	RankID string `json:"rank-id"`
	// Resolution is checkpointed before resource creation and never changed for this rank.
	// Absent resolution means initialization has not succeeded yet.
	// +optional
	Resolution *RankResolution `json:"resolution,omitempty"`
	// Resources is the checkpointed inventory, not evidence of successful creation.
	// +listType=map
	// +listMapKey=key
	// +optional
	Resources []RankResourceReference `json:"resources,omitempty"`
	// Conditions describe Applied and Ready for the observed ClusterPlan generation.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// RankResolution freezes the validated execution identity and cluster-local profile.
type RankResolution struct {
	// +required
	ExecutionHash string `json:"execution-hash"`
	// +required
	ProfileName string `json:"profile-name"`
	// +required
	ProfileGeneration int64 `json:"profile-generation"`
	// Profile is a snapshot, including for pre-installed defaults that may later be upgraded.
	// +required
	Profile InferenceProfileSpec `json:"profile"`

	// Retained for reporting while removed ranks drain.
	// +kubebuilder:validation:Enum=online;batch
	// +required
	WorkloadType string `json:"workload-type"`

	// Ordered accelerator-bearing pods in one chain, not replica counts.
	// +listType=atomic
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=1024
	// +required
	PodRequirements []PodRequirement `json:"pod-requirements"`
}

// PodRequirement is the frozen placement and GPU footprint of one logical pod.
type PodRequirement struct {
	// +kubebuilder:validation:MinLength=1
	// +required
	PoolID string `json:"pool-id"`
	// +kubebuilder:validation:MinLength=1
	// +required
	NodeTypeID string `json:"node-type-id"`
	// +kubebuilder:validation:Minimum=1
	// +required
	AcceleratorCount uint32 `json:"accelerator-count"`
}

// RankResourceReference identifies one directly managed downstream resource.
type RankResourceReference struct {
	// Key is the adapter's stable logical identity, independent of collection order.
	// +kubebuilder:validation:MinLength=1
	// +required
	Key string `json:"key"`
	// +required
	APIVersion string `json:"api-version"`
	// +required
	Kind string `json:"kind"`
	// +required
	Namespace string `json:"namespace"`
	// +required
	Name string `json:"name"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster

// ClusterPlan is the Schema for the clusterplans API
type ClusterPlan struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of ClusterPlan
	// +required
	Spec ClusterPlanSpec `json:"spec"`

	// status defines the observed state of ClusterPlan
	// +optional
	Status ClusterPlanStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// ClusterPlanList contains a list of ClusterPlan
type ClusterPlanList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []ClusterPlan `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &ClusterPlan{}, &ClusterPlanList{})
		return nil
	})
}
