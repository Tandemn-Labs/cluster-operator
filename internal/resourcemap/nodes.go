package resourcemap

import (
	"cmp"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"

	plannerv1alpha1 "github.com/Tandemn-Labs/cluster-operator/api/v1alpha1"
	"github.com/Tandemn-Labs/cluster-operator/internal/kube"
	rm "github.com/Tandemn-Labs/tdcp/resource-map/bindings/go/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

const externalID = "external"

type observedNode struct {
	node        *corev1.Node
	gpus        uint32
	allocated   uint64
	hasTandemn  bool
	allocations []*rm.PodAllocation
}

func (n *observedNode) allocate(allocation *rm.PodAllocation) {
	n.allocations = append(n.allocations, allocation)
	n.allocated += uint64(allocation.AcceleratorCount)
}

// Takes in all the nodes from cache, and filters to nodes we care about
// Namely nodes with that are healthy, with some GPUs, not fractional
func sourceNodes(nodes []corev1.Node) map[string]*observedNode {
	byName := make(map[string]*observedNode)
	for i := range nodes {
		node := &nodes[i]
		count, err := wholeGPUs(node.Status.Allocatable[kube.NVIDIAGPUResource])
		if err != nil || count == 0 || !nodeHealthy(node) || sharedGPU(node) {
			continue
		}
		byName[node.Name] = &observedNode{node: node, gpus: count}
	}
	return byName
}

func capacity(
	profile plannerv1alpha1.ClusterProfileSpec, nodes map[string]*observedNode, jobs []*rm.JobState,
) (*rm.CapacityPool, error) {
	nodeTypes := make(map[string]*rm.NodeType)
	for _, name := range slices.Sorted(maps.Keys(nodes)) {
		observed := nodes[name]
		node := observed.node
		if node.Spec.Unschedulable && !observed.hasTandemn {
			continue
		}
		instance := node.Labels[corev1.LabelInstanceTypeStable]
		model := acceleratorModel(profile, node)
		if instance == "" || model == "" {
			return nil, fmt.Errorf("node %s is missing instance type or accelerator model labels", node.Name)
		}
		interconnect := ""
		if profile.Cluster.Provider == "gcp" {
			interconnect = gcpInterconnect(instance)
		}
		if override, exists := profile.IntraNodeInterconnectOverrides[instance]; exists {
			interconnect = override
		}
		nodeType := nodeTypes[instance]
		if nodeType == nil {
			nodeType = &rm.NodeType{
				Id: instance, InstanceType: instance, AcceleratorModel: model, AcceleratorsPerNode: observed.gpus,
				AvailabilityModel:     rm.AvailabilityModel_AVAILABILITY_MODEL_RESERVED,
				IntraNodeInterconnect: interconnect,
			}
			nodeTypes[instance] = nodeType
		} else if nodeType.AcceleratorModel != model || nodeType.AcceleratorsPerNode != observed.gpus {
			return nil, fmt.Errorf("instance type %q has heterogeneous GPU configurations; node-type-id currently equals instance type", instance)
		}
		nodeType.TotalCount++
		if len(observed.allocations) == 0 {
			continue
		}
		occupancy := &rm.NodeOccupancy{
			Allocations: observed.allocations,
			Zone:        node.Labels[corev1.LabelTopologyZone],
		}
		if node.Spec.Unschedulable && observed.allocated < uint64(observed.gpus) {
			// Block spare GPUs without double-counting real external allocations.
			occupancy.Allocations = append(occupancy.Allocations,
				externalAllocation(observed.gpus-uint32(observed.allocated)))
		}
		slices.SortFunc(occupancy.Allocations, func(a, b *rm.PodAllocation) int {
			return cmp.Or(cmp.Compare(a.JobId, b.JobId), cmp.Compare(a.RankId, b.RankId), cmp.Compare(a.ChainId, b.ChainId),
				cmp.Compare(a.PodIndex, b.PodIndex), cmp.Compare(a.AcceleratorCount, b.AcceleratorCount))
		})
		nodeType.InUse = append(nodeType.InUse, occupancy)
	}
	if err := reserveAutoscaling(nodeTypes, jobs); err != nil {
		return nil, err
	}
	pool := &rm.CapacityPool{Id: DefaultPoolID}
	for _, id := range slices.Sorted(maps.Keys(nodeTypes)) {
		pool.NodeTypes = append(pool.NodeTypes, nodeTypes[id])
	}
	return pool, nil
}

// Checks for not terminating, condition is ready, and no pressures
func nodeHealthy(node *corev1.Node) bool {
	if !node.DeletionTimestamp.IsZero() {
		return false
	}
	ready := false
	for _, condition := range node.Status.Conditions {
		switch condition.Type {
		case corev1.NodeReady:
			ready = condition.Status == corev1.ConditionTrue
		case corev1.NodeMemoryPressure, corev1.NodeDiskPressure, corev1.NodePIDPressure, corev1.NodeNetworkUnavailable:
			if condition.Status == corev1.ConditionTrue {
				return false
			}
		}
	}
	return ready
}

func sharedGPU(node *corev1.Node) bool {
	product := node.Labels["nvidia.com/gpu.product"]
	if strings.Contains(product, "-MIG-") || strings.Contains(product, "-SHARED") {
		return true
	}
	switch node.Labels[corev1.LabelInstanceTypeStable] {
	case "g4-standard-6", "g4-standard-12", "g4-standard-24":
		return true
	}
	for _, key := range []string{"nvidia.com/gpu.sharing-strategy", "cloud.google.com/gke-gpu-sharing-strategy"} {
		if value := node.Labels[key]; value != "" && value != "none" {
			return true
		}
	}
	if replicas := node.Labels["nvidia.com/gpu.replicas"]; replicas != "" && replicas != "1" {
		return true
	}
	if config := node.Labels["nvidia.com/mig.config"]; config != "" && config != "all-disabled" {
		return true
	}
	if node.Labels["cloud.google.com/gke-gpu-partition-size"] != "" {
		return true
	}
	for name, quantity := range node.Status.Allocatable {
		if strings.HasPrefix(string(name), "nvidia.com/mig-") && quantity.Sign() > 0 {
			return true
		}
	}
	return false
}

func acceleratorModel(profile plannerv1alpha1.ClusterProfileSpec, node *corev1.Node) string {
	if profile.Cluster.Provider == "gcp" {
		key := "cloud.google.com/gke-accelerator"
		if profile.GCP != nil && profile.GCP.AcceleratorModelLabel != "" {
			key = profile.GCP.AcceleratorModelLabel
		}
		if model := node.Labels[key]; model != "" {
			return model
		}
	}
	key := profile.NodeDiscovery.AcceleratorModelLabel
	if key == "" {
		key = "nvidia.com/gpu.product"
	}
	return node.Labels[key]
}

func wholeGPUs(quantity resource.Quantity) (uint32, error) {
	count, exact := quantity.AsInt64()
	if !exact || count < 0 || count > math.MaxUint32 {
		return 0, fmt.Errorf("GPU quantity %q is not a supported whole-GPU count", quantity.String())
	}
	return uint32(count), nil
}

func externalAllocation(count uint32) *rm.PodAllocation {
	return &rm.PodAllocation{JobId: externalID, RankId: externalID, ChainId: externalID, AcceleratorCount: count}
}

// GCP's documented GPU interconnects: cloud.google.com/compute/docs/accelerator-optimized-machines.
func gcpInterconnect(instance string) string {
	switch {
	case strings.HasPrefix(instance, "a2-"), strings.HasPrefix(instance, "a3-"),
		strings.HasPrefix(instance, "a4-"), strings.HasPrefix(instance, "a4x-"), strings.HasPrefix(instance, "a5x-"):
		return "nvlink"
	case strings.HasPrefix(instance, "g2-"):
		return "pcie-gen4"
	case strings.HasPrefix(instance, "g4-"):
		return "pcie-gen5"
	default:
		return ""
	}
}
