package resourcemap

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	plannerv1alpha1 "github.com/Tandemn-Labs/cluster-operator/api/v1alpha1"
	"github.com/Tandemn-Labs/cluster-operator/internal/inference"
	rm "github.com/Tandemn-Labs/tdcp/resource-map/bindings/go/v1alpha1"
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const DefaultPoolID = "default"

//go:embed component-apis.json
var componentAPIsJSON []byte

var componentAPIs = func() map[string][]schema.GroupKind {
	var catalog map[string][]schema.GroupKind
	if err := json.Unmarshal(componentAPIsJSON, &catalog); err != nil {
		panic(fmt.Errorf("decode component-apis.json: %w", err))
	}
	for component, apis := range catalog {
		for _, api := range apis {
			if api.Group == "" || api.Kind == "" {
				panic(fmt.Errorf("component-apis.json: %q entries must have a group and kind", component))
			}
		}
	}
	return catalog
}()

// Collector reads one best-effort snapshot. Failed reads never become empty replacement maps.
type Collector struct {
	Reader client.Reader
}

// +kubebuilder:rbac:groups="",resources=nodes;pods,verbs=get;list
// +kubebuilder:rbac:groups=apiextensions.k8s.io,resources=customresourcedefinitions,verbs=get;list

func (c *Collector) Collect(ctx context.Context, profile *plannerv1alpha1.ClusterProfile) (*rm.ClusterResourceMap, error) {
	identity := profile.Spec.Cluster
	if identity.ClusterID == "" || strings.ContainsRune(identity.ClusterID, 0) {
		return nil, fmt.Errorf("cluster-id must be nonempty and contain no NUL")
	}
	selector, err := metav1.LabelSelectorAsSelector(&profile.Spec.NodeDiscovery.Selector)
	if err != nil {
		return nil, fmt.Errorf("invalid node discovery selector: %w", err)
	}
	snapshot := &rm.ClusterResourceMap{
		Cluster: &rm.ClusterIdentity{
			ClusterId: identity.ClusterID, DisplayName: identity.DisplayName,
			Provider: identity.Provider, Region: identity.Region,
		},
		CollectedAt: timestamppb.New(time.Now()),
		CurrentTick: uint64(profile.Status.CurrentTick),
	}
	for _, component := range profile.Spec.InstalledComponents {
		snapshot.InstalledComponents = append(snapshot.InstalledComponents,
			&rm.InstalledComponent{Name: component.Name, Version: component.Version})
	}

	// Based on declared ClusterProfile.InstalledComponents, check if relevant supporting APIs exists
	snapshot.ApiResources, err = c.apiResources(ctx, profile.Spec.InstalledComponents, componentAPIs)
	if err != nil {
		return nil, err
	}
	var plans plannerv1alpha1.ClusterPlanList
	if err := c.Reader.List(ctx, &plans); err != nil {
		return nil, fmt.Errorf("list ClusterPlans: %w", err)
	}
	var plan *plannerv1alpha1.ClusterPlan
	for i := range plans.Items {
		candidate := &plans.Items[i]
		if candidate.Spec.ClusterID != identity.ClusterID {
			return nil, fmt.Errorf("ClusterPlan %s cluster-id does not match ClusterProfile", candidate.Name)
		}
		if plan != nil {
			return nil, fmt.Errorf("expected one long-lived ClusterPlan, found more than one")
		}
		plan = candidate
		snapshot.CurrentTick = max(snapshot.CurrentTick, uint64(plan.Spec.PlanID))
	}
	var nodes corev1.NodeList
	if err := c.Reader.List(ctx, &nodes, client.MatchingLabelsSelector{Selector: selector}); err != nil {
		return nil, fmt.Errorf("list nodes: %w", err)
	}
	var pods corev1.PodList
	if err := c.Reader.List(ctx, &pods); err != nil {
		return nil, fmt.Errorf("list pods: %w", err)
	}
	slices.SortFunc(nodes.Items, func(a, b corev1.Node) int { return strings.Compare(a.Name, b.Name) })
	slices.SortFunc(pods.Items, func(a, b corev1.Pod) int {
		return strings.Compare(a.Namespace+"/"+a.Name, b.Namespace+"/"+b.Name)
	})
	jobs, allocations, err := c.jobs(ctx, plan, pods.Items)
	if err != nil {
		return nil, err
	}
	snapshot.Jobs = jobs
	pool, err := capacity(profile.Spec, nodes.Items, pods.Items, plan, allocations)
	if err != nil {
		return nil, err
	}
	if err := reserveAutoscaling(pool, jobs); err != nil {
		return nil, err
	}
	snapshot.CapacityPools = []*rm.CapacityPool{pool}
	return snapshot, nil
}

func (c *Collector) apiResources(
	ctx context.Context, components []plannerv1alpha1.InstalledComponent, catalog map[string][]schema.GroupKind,
) ([]*rm.ApiResource, error) {
	wanted := make(map[schema.GroupKind]struct{})
	for _, component := range components {
		for _, api := range catalog[component.Name] {
			wanted[api] = struct{}{}
		}
	}
	if len(wanted) == 0 {
		return nil, nil
	}
	var crds apiextensionsv1.CustomResourceDefinitionList
	if err := c.Reader.List(ctx, &crds); err != nil {
		return nil, fmt.Errorf("list CRDs for API resource discovery: %w", err)
	}
	var result []*rm.ApiResource
	for i := range crds.Items {
		crd := &crds.Items[i]
		key := schema.GroupKind{Group: crd.Spec.Group, Kind: crd.Spec.Names.Kind}
		if _, ok := wanted[key]; !ok {
			continue
		}
		if !crd.DeletionTimestamp.IsZero() || !slices.ContainsFunc(crd.Status.Conditions,
			func(condition apiextensionsv1.CustomResourceDefinitionCondition) bool {
				return condition.Type == apiextensionsv1.Established && condition.Status == apiextensionsv1.ConditionTrue
			}) {
			continue
		}
		api := &rm.ApiResource{Group: key.Group, Kind: key.Kind}
		for _, version := range crd.Spec.Versions {
			if version.Served {
				api.ServedVersions = append(api.ServedVersions, version.Name)
			}
		}
		if len(api.ServedVersions) > 0 {
			slices.Sort(api.ServedVersions)
			result = append(result, api)
			delete(wanted, key)
		}
	}
	slices.SortFunc(result, func(a, b *rm.ApiResource) int {
		return strings.Compare(a.Group+"/"+a.Kind, b.Group+"/"+b.Kind)
	})
	return result, nil
}

func reserveAutoscaling(pool *rm.CapacityPool, jobs []*rm.JobState) error {
	types := make(map[string]*rm.NodeType, len(pool.NodeTypes))
	for _, nodeType := range pool.NodeTypes {
		types[nodeType.Id] = nodeType
	}
	for _, job := range jobs {
		for _, rank := range job.Ranks {
			additional := int64(rank.MaxChains) - int64(len(rank.Chains))
			for _, requirement := range rank.PodRequirements {
				if requirement.PoolId != DefaultPoolID {
					return fmt.Errorf("rank %s/%s uses unsupported capacity pool %q", job.JobId, rank.RankId, requirement.PoolId)
				}
				nodeType := types[requirement.NodeTypeId]
				if nodeType == nil {
					// Keep requirements addressable without inventing available capacity.
					nodeType = &rm.NodeType{
						Id: requirement.NodeTypeId, InstanceType: requirement.NodeTypeId,
						AvailabilityModel: rm.AvailabilityModel_AVAILABILITY_MODEL_RESERVED,
					}
					types[nodeType.Id] = nodeType
					pool.NodeTypes = append(pool.NodeTypes, nodeType)
				}
			}
			if additional <= 0 || len(rank.PodRequirements) == 0 {
				continue
			}
			requirementsByType := make(map[string][]*rm.PodRequirement)
			for _, requirement := range rank.PodRequirements {
				requirementsByType[requirement.NodeTypeId] = append(requirementsByType[requirement.NodeTypeId], requirement)
			}
			for id, requirements := range requirementsByType {
				nodeType := types[id]
				nodeType.ReservedForAutoscaling = append(nodeType.ReservedForAutoscaling, &rm.AutoscalingReservation{
					JobId: job.JobId, RankId: rank.RankId,
					AdditionalChains: uint32(additional), PodRequirements: requirements,
				})
			}
		}
	}
	slices.SortFunc(pool.NodeTypes, func(a, b *rm.NodeType) int { return strings.Compare(a.Id, b.Id) })
	return nil
}

func managedPod(pod *corev1.Pod, plan *plannerv1alpha1.ClusterPlan) bool {
	return plan != nil && pod.Labels[inference.PlanUIDLabel] == string(plan.UID) &&
		pod.Annotations[inference.JobIDAnnotation] != "" && pod.Annotations[inference.RankAnnotation] != ""
}
