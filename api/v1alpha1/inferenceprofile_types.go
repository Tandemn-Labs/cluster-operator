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
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// InferenceProfileSpec supplies cluster-local configuration for one executor combination.
// +kubebuilder:validation:XValidation:rule="(self.framework == 'nvidia-dynamo') == has(self.dynamo)",message="the framework must have its matching configuration block"
type InferenceProfileSpec struct {
	// +kubebuilder:validation:Enum=nvidia-dynamo
	// +required
	Framework string `json:"framework"`

	// +kubebuilder:validation:Enum=vllm
	// +required
	Engine string `json:"engine"`

	// EngineVersion declares the engine version contained in the worker image.
	// +kubebuilder:validation:MinLength=1
	// +required
	EngineVersion string `json:"engine-version"`

	// ResourceMetadata applies to the DGD itself, not its Pods.
	// +optional
	ResourceMetadata WorkloadMetadata `json:"resource-metadata,omitempty"`

	// +optional
	Dynamo *DynamoProfileSpec `json:"dynamo,omitempty"`
}

// DynamoProfileSpec configures an aggregated Dynamo graph.
type DynamoProfileSpec struct {
	// RuntimeVersion overrides Dynamo's image-tag version detection, for custom image tags.
	// +kubebuilder:validation:Pattern=`^(0|[1-9][0-9]{0,3})\.(0|[1-9][0-9]{0,3})\.(0|[1-9][0-9]{0,3})$`
	// +optional
	RuntimeVersion string `json:"runtime-version,omitempty"`

	// +required
	Frontend DynamoComponentProfile `json:"frontend"`

	// +required
	Planner DynamoComponentProfile `json:"planner"`

	// +required
	Worker DynamoComponentProfile `json:"worker"`
}

// WorkloadMetadata configures labels and annotations at an explicit resource or Pod scope.
type WorkloadMetadata struct {
	// +optional
	Labels map[string]string `json:"labels,omitempty"`
	// +optional
	Annotations map[string]string `json:"annotations,omitempty"`
}

// DynamoComponentProfile customizes a component without overriding the rank's execution configuration.
type DynamoComponentProfile struct {
	// +kubebuilder:validation:MinLength=1
	// +required
	Image string `json:"image"`

	// +optional
	PodMetadata WorkloadMetadata `json:"pod-metadata,omitempty"`

	// +listType=map
	// +listMapKey=name
	// +optional
	Env []corev1.EnvVar `json:"env,omitempty"`

	// Resources supports cpu, memory and ephemeral-storage; GPU allocation comes from the rank.
	// +optional
	Resources corev1.ResourceRequirements `json:"resources,omitempty"`

	// NodeSelector adds constraints; the worker's instance type must match node-type-id.
	// +optional
	NodeSelector map[string]string `json:"node-selector,omitempty"`

	// +optional
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`

	// Leave unset for the planner; Dynamo manages its service account and RBAC.
	// +optional
	ServiceAccountName string `json:"service-account-name,omitempty"`

	// +optional
	RuntimeClassName *string `json:"runtime-class-name,omitempty"`

	// +listType=map
	// +listMapKey=name
	// +optional
	ImagePullSecrets []corev1.LocalObjectReference `json:"image-pull-secrets,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Namespaced,shortName=iprof
// +kubebuilder:printcolumn:name="Framework",type=string,JSONPath=`.spec.framework`
// +kubebuilder:printcolumn:name="Engine",type=string,JSONPath=`.spec.engine`
// +kubebuilder:printcolumn:name="Version",type=string,JSONPath=`.spec.engine-version`

// InferenceProfile is an operator-installed default or an administrator-supplied custom profile.
type InferenceProfile struct {
	metav1.TypeMeta `json:",inline"`
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`
	// +required
	Spec InferenceProfileSpec `json:"spec"`
}

// +kubebuilder:object:root=true

// InferenceProfileList contains a list of InferenceProfile.
type InferenceProfileList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []InferenceProfile `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &InferenceProfile{}, &InferenceProfileList{})
		return nil
	})
}
