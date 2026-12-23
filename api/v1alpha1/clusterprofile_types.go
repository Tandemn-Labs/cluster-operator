package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

const ClusterProfileName = "default"

// ClusterProfileSpec declares cluster identity and the resources visible to Tandemn.
// +kubebuilder:validation:XValidation:rule="!has(self.gcp) || self.cluster.provider == 'gcp'",message="gcp settings require provider=gcp"
type ClusterProfileSpec struct {
	// +required
	Cluster ClusterIdentity `json:"cluster"`
	// +listType=map
	// +listMapKey=name
	// +optional
	InstalledComponents []InstalledComponent `json:"installed-components,omitempty"`
	// Visibility only; this does not constrain worker placement.
	// +required
	NodeDiscovery NodeDiscoverySpec `json:"node-discovery"`
	// Overrides provider defaults; an empty value explicitly leaves the interconnect unknown.
	// +optional
	IntraNodeInterconnectOverrides map[string]string `json:"intra-node-interconnect-overrides,omitempty"`
	// +optional
	GCP *GCPDiscoverySpec `json:"gcp,omitempty"`
}

// ClusterIdentity identifies the cluster in the control plane.
type ClusterIdentity struct {
	// Keep the durable counter associated with the same remote history.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="cluster-id is immutable"
	// +kubebuilder:validation:XValidation:rule="!self.contains('\\u0000')",message="cluster-id must not contain NUL"
	// +required
	ClusterID string `json:"cluster-id"`
	// +optional
	DisplayName string `json:"display-name,omitempty"`
	// +kubebuilder:validation:MinLength=1
	// +required
	Provider string `json:"provider"`
	// +optional
	Region string `json:"region,omitempty"`
}

// InstalledComponent is administrator-declared software inventory.
type InstalledComponent struct {
	// +kubebuilder:validation:Enum=nvidia-dynamo
	// +required
	Name string `json:"name"`
	// +kubebuilder:validation:MinLength=1
	// +required
	Version string `json:"version"`
}

// NodeDiscoverySpec selects nodes for reporting.
type NodeDiscoverySpec struct {
	// An explicit {} exposes all nodes; omission is not allowed.
	// +required
	Selector metav1.LabelSelector `json:"selector"`
	// Defaults to nvidia.com/gpu.product outside GCP.
	// +kubebuilder:validation:MinLength=1
	// +optional
	AcceleratorModelLabel string `json:"accelerator-model-label,omitempty"`
}

// GCPDiscoverySpec configures label-based GCP discovery without cloud API credentials.
type GCPDiscoverySpec struct {
	// Defaults to cloud.google.com/gke-accelerator; falls back to the common discovery label.
	// +kubebuilder:validation:MinLength=1
	// +optional
	AcceleratorModelLabel string `json:"accelerator-model-label,omitempty"`
}

// ClusterProfileStatus stores reporting state. Preserve it when restoring this object.
type ClusterProfileStatus struct {
	// Persisted before submission; gaps after failures are intentional.
	// +kubebuilder:validation:Minimum=0
	// +optional
	LogicalCounter int64 `json:"logical-counter,omitempty"`
	// Latest plan-id seen, whether or not it has been reconciled.
	// +kubebuilder:validation:Minimum=0
	// +optional
	CurrentTick int64 `json:"current-tick,omitempty"`
	// +optional
	LastSubmittedAt *metav1.Time `json:"last-submitted-at,omitempty"`
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster,shortName=cprof
// +kubebuilder:subresource:status
// +kubebuilder:validation:XValidation:rule="self.metadata.name == 'default'",message="the singleton ClusterProfile must be named default"
// +kubebuilder:printcolumn:name="Cluster",type=string,JSONPath=`.spec.cluster.cluster-id`
// +kubebuilder:printcolumn:name="Submitted",type=date,JSONPath=`.status.last-submitted-at`

// ClusterProfile is the cluster manager's configuration and durable reporting state.
type ClusterProfile struct {
	metav1.TypeMeta `json:",inline"`
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`
	// +required
	Spec ClusterProfileSpec `json:"spec"`
	// +optional
	Status ClusterProfileStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// ClusterProfileList contains ClusterProfiles.
type ClusterProfileList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []ClusterProfile `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &ClusterProfile{}, &ClusterProfileList{})
		return nil
	})
}
