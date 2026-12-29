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
	dynamov1beta1 "github.com/ai-dynamo/dynamo/deploy/operator/api/v1beta1"
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/cache"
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
	Cache     client.Reader
	APIReader client.Reader
}

// SetupCache registers the additional informers before the manager's initial cache sync.
func SetupCache(ctx context.Context, c cache.Cache) error {
	// Register Node informer
	if _, err := c.GetInformer(ctx, &corev1.Node{}); err != nil {
		return fmt.Errorf("watch nodes: %w", err)
	}

	// Register Pod informer
	return c.IndexField(ctx, &corev1.Pod{}, gpuRequestIndex, gpuPodKeys)
}

// +kubebuilder:rbac:groups="",resources=nodes;pods,verbs=get;list;watch
// +kubebuilder:rbac:groups=apiextensions.k8s.io,resources=customresourcedefinitions,verbs=get;list

// Main snapshot producing function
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

	// Get the ClusterPlan, checks that there exists only ONE ClusterPlan in the cluster
	var plans plannerv1alpha1.ClusterPlanList
	if err := c.Cache.List(ctx, &plans); err != nil {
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

	// Get node list filtered by label selector
	var nodes corev1.NodeList
	if err := c.Cache.List(ctx, &nodes, client.MatchingLabelsSelector{Selector: selector}); err != nil {
		return nil, fmt.Errorf("list nodes: %w", err)
	}

	var pods corev1.PodList
	if err := c.Cache.List(ctx, &pods, client.MatchingFields{gpuRequestIndex: gpuRequested}); err != nil {
		return nil, fmt.Errorf("list pods: %w", err)
	}

	readiness, err := c.dynamoReadiness(ctx, plan)
	if err != nil {
		return nil, err
	}

	jobs, pool, err := buildViews(profile.Spec, plan, nodes.Items, pods.Items, readiness)
	if err != nil {
		return nil, err
	}
	snapshot.Jobs = jobs
	snapshot.CapacityPools = []*rm.CapacityPool{pool}
	return snapshot, nil
}

func buildViews(
	profile plannerv1alpha1.ClusterProfileSpec, plan *plannerv1alpha1.ClusterPlan,
	nodes []corev1.Node, pods []corev1.Pod, readiness map[rankKey]metav1.Condition,
) ([]*rm.JobState, *rm.CapacityPool, error) {
	byNode := sourceNodes(nodes)
	ranks := sourceRanks(plan)
	if err := observePods(plan, pods, ranks, byNode); err != nil {
		return nil, nil, err
	}

	// Produce Jobs first so reservations exclude every observed chain, including unbound ones.
	jobs, err := buildJobs(ranks, readiness)
	if err != nil {
		return nil, nil, err
	}
	pool, err := capacity(profile, byNode, jobs)
	if err != nil {
		return nil, nil, err
	}
	return jobs, pool, nil
}

func (c *Collector) dynamoReadiness(ctx context.Context, plan *plannerv1alpha1.ClusterPlan) (map[rankKey]metav1.Condition, error) {
	if plan == nil {
		return nil, nil
	}
	readiness := make(map[rankKey]metav1.Condition)
	for _, rank := range plan.Status.Ranks {
		for _, reference := range rank.Resources {
			if reference.Kind != "DynamoGraphDeployment" {
				continue
			}
			dgd := &dynamov1beta1.DynamoGraphDeployment{}
			key := client.ObjectKey{Namespace: reference.Namespace, Name: reference.Name}
			if err := c.Cache.Get(ctx, key, dgd); err != nil {
				if apierrors.IsNotFound(err) {
					continue
				}
				return nil, fmt.Errorf("read DGD %s: %w", key, err)
			}
			if !metav1.IsControlledBy(dgd, plan) {
				return nil, fmt.Errorf("DGD %s is not owned by the source ClusterPlan", key)
			}
			condition := (inference.Dynamo{}).Readiness([]inference.Resource{{Key: reference.Key, Object: dgd}})
			if condition.Status != metav1.ConditionTrue {
				readiness[rankKey{rank.JobID, rank.RankID}] = condition
			}
		}
	}
	return readiness, nil
}

// Function to check what APIs are being served in the cluster right now
// What APIs to check is based on what installed components are declared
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
	if err := c.APIReader.List(ctx, &crds); err != nil {
		return nil, fmt.Errorf("list CRDs for API resource discovery: %w", err)
	}
	var result []*rm.ApiResource
	for i := range crds.Items {
		crd := &crds.Items[i]
		key := schema.GroupKind{Group: crd.Spec.Group, Kind: crd.Spec.Names.Kind}
		if _, ok := wanted[key]; !ok {
			continue
		}
		// Exclude the specific API if its in deletion or if the CRD condition is NOT Established & True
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

func reserveAutoscaling(types map[string]*rm.NodeType, jobs []*rm.JobState) error {
	for _, job := range jobs {
		for _, rank := range job.Ranks {
			additional := int64(rank.MaxChains) - int64(len(rank.Chains))
			requirementsByType := make(map[string][]*rm.PodRequirement)
			for _, requirement := range rank.PodRequirements {
				if requirement.PoolId != DefaultPoolID {
					return fmt.Errorf("rank %s/%s uses unsupported capacity pool %q", job.JobId, rank.RankId, requirement.PoolId)
				}
				if additional > 0 && types[requirement.NodeTypeId] != nil {
					requirementsByType[requirement.NodeTypeId] = append(requirementsByType[requirement.NodeTypeId], requirement)
				}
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
	return nil
}
