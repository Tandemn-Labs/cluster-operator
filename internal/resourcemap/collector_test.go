package resourcemap

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"reflect"
	"slices"
	"testing"
	"time"

	plannerv1alpha1 "github.com/Tandemn-Labs/cluster-operator/api/v1alpha1"
	"github.com/Tandemn-Labs/cluster-operator/internal/inference"
	rm "github.com/Tandemn-Labs/tdcp/resource-map/bindings/go/v1alpha1"
	dynamov1beta1 "github.com/ai-dynamo/dynamo/deploy/operator/api/v1beta1"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/yaml"
)

const (
	testInstance      = "g4-standard-384"
	testDynamoName    = "nvidia-dynamo"
	testDynamoVersion = "1.7.0"
	testEngineVersion = "0.33.0"
)

type fixture struct {
	profile *plannerv1alpha1.ClusterProfile
	plan    *plannerv1alpha1.ClusterPlan
	client  client.Client
}

func newFixture(t *testing.T, sameNode bool) fixture {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, register := range []func(*runtime.Scheme) error{
		corev1.AddToScheme, plannerv1alpha1.AddToScheme, dynamov1beta1.AddToScheme, apiextensionsv1.AddToScheme,
	} {
		if err := register(scheme); err != nil {
			t.Fatal(err)
		}
	}
	profile := &plannerv1alpha1.ClusterProfile{
		Name: plannerv1alpha1.ClusterProfileName, UID: "profile-uid", Generation: 1,
		Spec: plannerv1alpha1.ClusterProfileSpec{
			Cluster: plannerv1alpha1.ClusterIdentity{ClusterID: "cluster", Provider: "gcp", Region: "us-east1"},
			NodeDiscovery: plannerv1alpha1.NodeDiscoverySpec{
				Selector: metav1.LabelSelector{MatchLabels: map[string]string{"visible": "true"}},
			},
		},
	}
	rank := plannerv1alpha1.RankSpec{
		Type: "online", JobID: "job", RankID: "rank", PoolID: DefaultPoolID,
		NodeTypeID: testInstance, Model: "model", MinChains: 1, MaxChains: 5,
		Parallelism: plannerv1alpha1.ParallelismSpec{TP: 4, PP: 2, SameNode: sameNode},
		Executors: plannerv1alpha1.ExecutorSpec{
			Framework: testDynamoName, Engine: "vllm", EngineVersion: testEngineVersion,
		},
	}
	requirements, err := (inference.Dynamo{}).PodRequirements(rank)
	if err != nil {
		t.Fatal(err)
	}
	plan := &plannerv1alpha1.ClusterPlan{
		Name: "plan", UID: "plan-uid", Generation: 1,
		Spec: plannerv1alpha1.ClusterPlanSpec{ClusterID: "cluster", PlanID: 7, Ranks: []plannerv1alpha1.RankSpec{rank}},
		Status: plannerv1alpha1.ClusterPlanStatus{Ranks: []plannerv1alpha1.RankStatus{{
			JobID: rank.JobID, RankID: rank.RankID,
			Resolution: &plannerv1alpha1.RankResolution{
				ExecutionHash: inference.ExecutionHash(rank), ProfileName: "profile", ProfileGeneration: 1,
				WorkloadType: rank.Type, PodRequirements: requirements,
				Profile: plannerv1alpha1.InferenceProfileSpec{
					Framework: rank.Executors.Framework, Engine: rank.Executors.Engine, EngineVersion: rank.Executors.EngineVersion,
					Dynamo: &plannerv1alpha1.DynamoProfileSpec{
						RuntimeVersion: testDynamoVersion, Worker: plannerv1alpha1.DynamoComponentProfile{Image: "worker:1.7.0"},
					},
				},
			},
		}}},
	}
	kube := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(profile, plan, &dynamov1beta1.DynamoGraphDeployment{}).
		WithObjects(profile, plan).Build()
	return fixture{profile: profile, plan: plan, client: kube}
}

func gpuNode(name string) *corev1.Node {
	return &corev1.Node{
		Name: name,
		Labels: map[string]string{
			"visible": "true", inference.InstanceTypeLabel: testInstance,
			"cloud.google.com/gke-accelerator": "nvidia-rtx-pro-6000",
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{inference.GPUResource: resource.MustParse("8")},
			Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
}

func gpuPod(name, node string, count int) *corev1.Pod {
	return &corev1.Pod{
		Name: name, Namespace: "workloads", UID: types.UID(name),
		CreationTimestamp: metav1.NewTime(time.Unix(1, 0)),
		Spec: corev1.PodSpec{
			NodeName: node,
			Containers: []corev1.Container{{Name: "main", Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{inference.GPUResource: resource.MustParse(fmt.Sprint(count))},
			}}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}},
	}
}

func ownPod(pod *corev1.Pod, f fixture) *corev1.Pod {
	if pod.Labels == nil {
		pod.Labels = make(map[string]string)
	}
	pod.Labels[inference.PlanUIDLabel] = string(f.plan.UID)
	pod.Annotations = map[string]string{inference.JobIDAnnotation: "job", inference.RankAnnotation: "rank"}
	return pod
}

func lwsPod(name, node, group string, index int, f fixture) *corev1.Pod {
	pod := ownPod(gpuPod(name, node, 4), f)
	pod.Labels["leaderworkerset.sigs.k8s.io/name"] = "workers"
	pod.Labels["leaderworkerset.sigs.k8s.io/group-index"] = group
	pod.Labels["leaderworkerset.sigs.k8s.io/worker-index"] = fmt.Sprint(index)
	return pod
}

func createObjects(t *testing.T, kube client.Client, objects ...client.Object) {
	t.Helper()
	for _, object := range objects {
		if err := kube.Create(t.Context(), object); err != nil {
			t.Fatal(err)
		}
	}
}

func collect(t *testing.T, f fixture) *rm.ClusterResourceMap {
	t.Helper()
	snapshot, err := (&Collector{Reader: f.client}).Collect(t.Context(), f.profile)
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}

func TestSourceRequirementsReserveWithoutSyntheticChains(t *testing.T) {
	for _, sameNode := range []bool{true, false} {
		t.Run(fmt.Sprint(sameNode), func(t *testing.T) {
			f := newFixture(t, sameNode)
			createObjects(t, f.client, gpuNode("idle"))
			snapshot := collect(t, f)
			rank := snapshot.Jobs[0].Ranks[0]
			if snapshot.CurrentTick != 7 || rank.MinChains != 1 || rank.MaxChains != 5 || len(rank.Chains) != 0 {
				t.Fatalf("unexpected source state: %v", snapshot)
			}
			if rank.Runtime.FrameworkVersion != testDynamoVersion || rank.Runtime.EngineVersion != testEngineVersion {
				t.Fatalf("runtime must come from the frozen profile: %v", rank.Runtime)
			}
			want := []uint32{8}
			if !sameNode {
				want = []uint32{4, 4}
			}
			got := make([]uint32, 0, len(rank.PodRequirements))
			for _, requirement := range rank.PodRequirements {
				got = append(got, requirement.AcceleratorCount)
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("requirements: got %v, want %v", got, want)
			}
			nodeType := snapshot.CapacityPools[0].NodeTypes[0]
			reservation := nodeType.ReservedForAutoscaling[0]
			if nodeType.TotalCount != 1 || len(nodeType.InUse) != 0 || reservation.AdditionalChains != 5 ||
				len(reservation.PodRequirements) != len(want) {
				t.Fatalf("unexpected capacity accounting: %v", nodeType)
			}
			if nodeType.AvailabilityModel != rm.AvailabilityModel_AVAILABILITY_MODEL_RESERVED ||
				nodeType.PricePerNodeHour != "" || nodeType.IntraNodeInterconnect != "pcie-gen5" {
				t.Fatalf("unexpected node metadata: %v", nodeType)
			}
		})
	}
}

func TestExistingPodsDriveChainsOccupancyAndReservations(t *testing.T) {
	f := newFixture(t, false)
	createObjects(t, f.client,
		gpuNode("n0"), gpuNode("n1"),
		lwsPod("c0p0", "n0", "0", 0, f), lwsPod("c0p1", "n0", "0", 1, f),
		lwsPod("c1p0", "n1", "1", 0, f), lwsPod("c2p0", "", "2", 0, f),
		gpuPod("external-gpu", "n1", 2), gpuPod("external-cpu", "n1", 0),
	)
	snapshot := collect(t, f)
	rank := snapshot.Jobs[0].Ranks[0]
	if len(rank.Chains) != 3 || len(rank.Chains[1].Pods) != 1 || len(rank.Chains[2].Pods) != 1 {
		t.Fatalf("only existing Pods should appear: %v", rank.Chains)
	}
	if rank.Chains[0].Status.Phase != rm.WorkloadPhase_WORKLOAD_PHASE_RUNNING ||
		rank.Chains[1].Status.Reason != "IncompleteChain" ||
		rank.Chains[2].Pods[0].Status.Phase != rm.WorkloadPhase_WORKLOAD_PHASE_UNBOUND {
		t.Fatalf("incorrect chain lifecycle: %v", rank.Chains)
	}
	nodeType := snapshot.CapacityPools[0].NodeTypes[0]
	if len(nodeType.InUse) != 2 || nodeType.ReservedForAutoscaling[0].AdditionalChains != 2 {
		t.Fatalf("incorrect allocation/reservation accounting: %v", nodeType)
	}
	var own, external, zero int
	for _, occupancy := range nodeType.InUse {
		for _, allocation := range occupancy.Allocations {
			if allocation.JobId == externalID {
				external++
				if allocation.RankId != externalID || allocation.ChainId != externalID {
					t.Fatal("external IDs must all be anonymous")
				}
				if allocation.AcceleratorCount == 0 {
					zero++
				}
			} else {
				own++
				if allocation.PodIndex >= uint32(len(rank.PodRequirements)) || allocation.AcceleratorCount != 4 {
					t.Fatalf("invalid source requirement reference: %v", allocation)
				}
			}
		}
	}
	if own != 3 || external != 2 || zero != 1 {
		t.Fatalf("allocation counts: own=%d external=%d cpu=%d", own, external, zero)
	}
}

func TestCordonExceptionBlocksOnlySpareCapacity(t *testing.T) {
	for _, ownGPUs := range []int{0, 4, 8} {
		t.Run(fmt.Sprint(ownGPUs), func(t *testing.T) {
			f := newFixture(t, true)
			node, empty := gpuNode("occupied"), gpuNode("empty")
			node.Spec.Unschedulable, empty.Spec.Unschedulable = true, true
			createObjects(t, f.client, node, empty, ownPod(gpuPod("worker", node.Name, ownGPUs), f))
			if ownGPUs == 4 {
				createObjects(t, f.client, gpuPod("other", node.Name, 2))
			}
			snapshot := collect(t, f)
			nodeType := snapshot.CapacityPools[0].NodeTypes[0]
			if nodeType.TotalCount != 1 || len(nodeType.InUse) != 1 {
				t.Fatalf("only the cordoned node with Tandemn workloads should be included: %v", nodeType)
			}
			var total, external uint32
			for _, allocation := range nodeType.InUse[0].Allocations {
				total += allocation.AcceleratorCount
				if allocation.JobId == externalID {
					external += allocation.AcceleratorCount
				}
			}
			if total != 8 || external != uint32(8-ownGPUs) {
				t.Fatalf("cordon accounting must conserve capacity: total=%d external=%d own=%d", total, external, ownGPUs)
			}
		})
	}
}

func TestNodeEligibilityAndIgnoredTaints(t *testing.T) {
	f := newFixture(t, true)
	tainted := gpuNode("tainted")
	tainted.Spec.Taints = []corev1.Taint{{Key: "dedicated", Value: "other", Effect: corev1.TaintEffectNoSchedule}}
	hidden := gpuNode("hidden")
	hidden.Labels["visible"] = "false"
	notReady := gpuNode("notready")
	notReady.Status.Conditions[0].Status = corev1.ConditionUnknown
	pressure := gpuNode("pressure")
	pressure.Status.Conditions = append(pressure.Status.Conditions,
		corev1.NodeCondition{Type: corev1.NodeDiskPressure, Status: corev1.ConditionTrue})
	cpu := gpuNode("cpu")
	delete(cpu.Status.Allocatable, inference.GPUResource)
	shared := gpuNode("shared")
	shared.Labels["nvidia.com/gpu.replicas"] = "2"
	mig := gpuNode("mig")
	mig.Status.Allocatable["nvidia.com/mig-1g.10gb"] = resource.MustParse("7")
	fractional := gpuNode("fractional")
	fractional.Status.Allocatable[inference.GPUResource] = resource.MustParse("0.5")
	vgpu := gpuNode("vgpu")
	vgpu.Labels[inference.InstanceTypeLabel] = "g4-standard-6"
	singleMIG := gpuNode("single-mig")
	singleMIG.Labels["nvidia.com/gpu.product"] = "NVIDIA-A100-SXM4-40GB-MIG-1g.5gb"
	createObjects(t, f.client, tainted, hidden, notReady, pressure, cpu, shared, mig, fractional, vgpu, singleMIG,
		ownPod(gpuPod("unhealthy-worker", notReady.Name, 8), f))
	snapshot := collect(t, f)
	if got := snapshot.CapacityPools[0].NodeTypes[0].TotalCount; got != 1 {
		t.Fatalf("expected only the tainted healthy node, got %d", got)
	}
	if len(snapshot.Jobs[0].Ranks[0].Chains) != 1 {
		t.Fatal("workload observation must not be filtered by host eligibility")
	}
}

func TestDiscoveryMetadataAndHeterogeneousTypeRejection(t *testing.T) {
	f := newFixture(t, true)
	f.profile.Spec.IntraNodeInterconnectOverrides = map[string]string{testInstance: "custom"}
	node := gpuNode("n0")
	delete(node.Labels, "cloud.google.com/gke-accelerator")
	node.Labels["custom-gpu"] = "gpu-model"
	f.profile.Spec.GCP = &plannerv1alpha1.GCPDiscoverySpec{AcceleratorModelLabel: "custom-gpu"}
	createObjects(t, f.client, node)
	nodeType := collect(t, f).CapacityPools[0].NodeTypes[0]
	if nodeType.AcceleratorModel != "gpu-model" || nodeType.IntraNodeInterconnect != "custom" {
		t.Fatalf("discovery settings were not honored: %v", nodeType)
	}
	other := node.DeepCopy()
	other.Name = "n1"
	other.ResourceVersion = ""
	other.Status.Allocatable[inference.GPUResource] = resource.MustParse("4")
	createObjects(t, f.client, other)
	if _, err := (&Collector{Reader: f.client}).Collect(t.Context(), f.profile); err == nil {
		t.Fatal("heterogeneous GPUs under one node-type ID must not be combined")
	}
}

func TestAbsentTypeKeepsZeroCapacityReservations(t *testing.T) {
	f := newFixture(t, false)
	snapshot := collect(t, f)
	nodeType := snapshot.CapacityPools[0].NodeTypes[0]
	if nodeType.TotalCount != 0 || nodeType.Id != testInstance || nodeType.ReservedForAutoscaling[0].AdditionalChains != 5 {
		t.Fatalf("missing hosts should not erase reservations or invent capacity: %v", nodeType)
	}
}

func TestFrozenRuntimeRequirementsAndLiveBounds(t *testing.T) {
	f := newFixture(t, false)
	f.plan.Spec.Ranks[0].MinChains, f.plan.Spec.Ranks[0].MaxChains = 2, 9
	f.plan.Spec.Ranks[0].Executors.EngineVersion = "changed"
	if err := f.client.Update(t.Context(), f.plan); err != nil {
		t.Fatal(err)
	}
	rank := collect(t, f).Jobs[0].Ranks[0]
	if rank.MinChains != 2 || rank.MaxChains != 9 || rank.Runtime.EngineVersion != testEngineVersion ||
		len(rank.PodRequirements) != 2 || rank.PodRequirements[0].AcceleratorCount != 4 {
		t.Fatalf("bounds should be live while execution remains frozen: %v", rank)
	}
}

func TestRemovedRanksKeepExistingPodsWithoutReservations(t *testing.T) {
	f := newFixture(t, true)
	f.plan.Spec.Ranks = nil
	if err := f.client.Update(t.Context(), f.plan); err != nil {
		t.Fatal(err)
	}
	createObjects(t, f.client, gpuNode("n0"), ownPod(gpuPod("draining", "n0", 8), f))
	snapshot := collect(t, f)
	rank := snapshot.Jobs[0].Ranks[0]
	if len(rank.Chains) != 1 || rank.MaxChains != 0 || len(snapshot.CapacityPools[0].NodeTypes[0].ReservedForAutoscaling) != 0 {
		t.Fatalf("removed rank lost observed work or retained future demand: %v", snapshot)
	}
}

func TestDynamoCapabilitiesReflectEstablishedServedCRDs(t *testing.T) {
	f := newFixture(t, true)
	dynamoGroup := dynamov1beta1.GroupVersion.Group
	dgd := schema.GroupKind{Group: dynamoGroup, Kind: "DynamoGraphDeployment"}
	dcd := schema.GroupKind{Group: dynamoGroup, Kind: "DynamoComponentDeployment"}
	dgdsa := schema.GroupKind{Group: dynamoGroup, Kind: "DynamoGraphDeploymentScalingAdapter"}
	grove := schema.GroupKind{Group: "grove.io", Kind: "PodCliqueSet"}
	lws := schema.GroupKind{Group: "leaderworkerset.x-k8s.io", Kind: "LeaderWorkerSet"}
	unlisted := schema.GroupKind{Group: dynamoGroup, Kind: "DynamoUnlisted"}
	for i, api := range []schema.GroupKind{
		dgd, dcd, dgdsa, grove, lws, unlisted,
		{Group: "other.example", Kind: dgd.Kind},
		{Group: dynamoGroup, Kind: "DynamoModel"},
		{Group: dynamoGroup, Kind: "DynamoGraphDeploymentRun"},
	} {
		crd := &apiextensionsv1.CustomResourceDefinition{
			Name: fmt.Sprintf("crd-%d", i),
			Spec: apiextensionsv1.CustomResourceDefinitionSpec{
				Group: api.Group, Names: apiextensionsv1.CustomResourceDefinitionNames{Kind: api.Kind},
				Versions: []apiextensionsv1.CustomResourceDefinitionVersion{
					{Name: "v1beta1", Served: true}, {Name: "v1alpha1", Served: true}, {Name: "v1", Served: false},
				},
			},
			Status: apiextensionsv1.CustomResourceDefinitionStatus{Conditions: []apiextensionsv1.CustomResourceDefinitionCondition{{
				Type: apiextensionsv1.Established, Status: apiextensionsv1.ConditionTrue,
			}}},
		}
		if api.Kind == "DynamoModel" {
			crd.Status.Conditions = nil
		}
		if api.Kind == "DynamoGraphDeploymentRun" {
			crd.Finalizers = []string{"test/hold"}
		}
		createObjects(t, f.client, crd)
		if len(crd.Finalizers) > 0 {
			if err := f.client.Delete(t.Context(), crd); err != nil {
				t.Fatal(err)
			}
		}
	}

	if got := collect(t, f).ApiResources; len(got) != 0 {
		t.Fatalf("reported APIs without a declared component: %v", got)
	}
	f.profile.Spec.InstalledComponents = []plannerv1alpha1.InstalledComponent{{Name: testDynamoName, Version: testDynamoVersion}}
	checkResources := func(t *testing.T, resources []*rm.ApiResource, want ...schema.GroupKind) {
		t.Helper()
		got := make([]schema.GroupKind, 0, len(resources))
		for _, api := range resources {
			got = append(got, schema.GroupKind{Group: api.Group, Kind: api.Kind})
			if !slices.Equal(api.ServedVersions, []string{"v1alpha1", "v1beta1"}) {
				t.Fatalf("wrong served versions: %v", api)
			}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("reported APIs %v, want %v", got, want)
		}
	}
	checkResources(t, collect(t, f).ApiResources, grove, lws, dcd, dgd, dgdsa)

	t.Run("shared CRDs across components", func(t *testing.T) {
		catalog := map[string][]schema.GroupKind{
			"first":      {dgd, grove},
			"second":     {lws, grove},
			"undeclared": {unlisted},
		}
		components := []plannerv1alpha1.InstalledComponent{{Name: "first"}, {Name: "second"}}
		got, err := (&Collector{Reader: f.client}).apiResources(t.Context(), components, catalog)
		if err != nil {
			t.Fatal(err)
		}
		checkResources(t, got, grove, lws, dgd)
	})
}

func TestAPIResourcesReadFailure(t *testing.T) {
	collector := &Collector{Reader: failedListReader{}}
	if _, err := collector.apiResources(t.Context(), nil, componentAPIs); err != nil {
		t.Fatalf("no declared components should skip the CRD read: %v", err)
	}
	components := []plannerv1alpha1.InstalledComponent{{Name: testDynamoName, Version: testDynamoVersion}}
	if _, err := collector.apiResources(t.Context(), components, componentAPIs); !errors.Is(err, errRead) {
		t.Fatalf("expected CRD list failure, got %v", err)
	}
}

func TestComponentAPICatalogMatchesClusterProfile(t *testing.T) {
	data, err := os.ReadFile("../../config/crd/bases/planner.tandemn.com_clusterprofiles.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var crd apiextensionsv1.CustomResourceDefinition
	if err := yaml.UnmarshalStrict(data, &crd); err != nil {
		t.Fatal(err)
	}
	want := slices.Sorted(maps.Keys(componentAPIs))
	for _, version := range crd.Spec.Versions {
		spec := version.Schema.OpenAPIV3Schema.Properties["spec"]
		items := spec.Properties["installed-components"].Items
		if items == nil || items.Schema == nil {
			t.Fatalf("ClusterProfile %s lacks an installed-components schema", version.Name)
		}
		var names []string
		for _, entry := range items.Schema.Properties["name"].Enum {
			var name string
			if err := json.Unmarshal(entry.Raw, &name); err != nil {
				t.Fatal(err)
			}
			names = append(names, name)
		}
		slices.Sort(names)
		if !slices.Equal(names, want) {
			t.Fatalf("ClusterProfile %s allows %v, catalog contains %v", version.Name, names, want)
		}
	}
}

func TestEffectiveGPURequestsIncludeRestartableInitContainers(t *testing.T) {
	pod := gpuPod("worker", "n0", 2)
	pod.Spec.InitContainers = []corev1.Container{
		{Name: "sidecar", RestartPolicy: new(corev1.ContainerRestartPolicyAlways),
			Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{inference.GPUResource: resource.MustParse("1")}}},
		{Name: "init", Resources: corev1.ResourceRequirements{
			Requests: corev1.ResourceList{inference.GPUResource: resource.MustParse("4")},
		}},
	}
	count, err := podGPUs(pod)
	if err != nil || count != 5 {
		t.Fatalf("effective scheduling request: count=%d err=%v", count, err)
	}
}

func TestPodPhasesAndTerminalAllocationRelease(t *testing.T) {
	f := newFixture(t, true)
	failed := ownPod(gpuPod("failed", "n0", 8), f)
	failed.Status.Phase, failed.Status.Reason = corev1.PodFailed, "Evicted"
	draining := ownPod(gpuPod("draining", "n0", 8), f)
	draining.Finalizers = []string{"test/hold"}
	createObjects(t, f.client, gpuNode("n0"), failed, draining)
	if err := f.client.Delete(t.Context(), draining); err != nil {
		t.Fatal(err)
	}
	snapshot := collect(t, f)
	chains := snapshot.Jobs[0].Ranks[0].Chains
	if !slices.ContainsFunc(chains, func(chain *rm.ChainState) bool {
		return chain.Status.Phase == rm.WorkloadPhase_WORKLOAD_PHASE_FAILED
	}) || !slices.ContainsFunc(chains, func(chain *rm.ChainState) bool { return chain.Status.Reason == "Draining" }) {
		t.Fatalf("missing failure/draining observation: %v", chains)
	}
	occupancy := snapshot.CapacityPools[0].NodeTypes[0].InUse
	if len(occupancy) != 1 || len(occupancy[0].Allocations) != 1 || occupancy[0].Allocations[0].ChainId != "draining" {
		t.Fatalf("only the draining pod should retain its allocation: %v", occupancy)
	}
}

func TestRuntimeVersionUsesSourceOverrideOrSemanticImageTag(t *testing.T) {
	for _, tc := range []struct{ image, override, want string }{
		{image: "registry:5000/worker:v1.7.0-dev@sha256:abc", want: testDynamoVersion},
		{image: "worker:latest", want: ""},
		{image: "registry:5000/worker", want: ""},
		{image: "worker@sha256:abc", override: "1.8.0", want: "1.8.0"},
	} {
		profile := plannerv1alpha1.InferenceProfileSpec{Dynamo: &plannerv1alpha1.DynamoProfileSpec{
			RuntimeVersion: tc.override, Worker: plannerv1alpha1.DynamoComponentProfile{Image: tc.image},
		}}
		if got := runtimeConfig(profile).FrameworkVersion; got != tc.want {
			t.Fatalf("runtime %v: got %q, want %q", tc, got, tc.want)
		}
	}
}

var errRead = errors.New("injected read failure")
