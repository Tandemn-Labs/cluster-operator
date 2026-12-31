package controller

import (
	"context"
	"net"

	plannerv1alpha1 "github.com/Tandemn-Labs/cluster-operator/api/v1alpha1"
	"github.com/Tandemn-Labs/cluster-operator/internal/resourcemap"
	rm "github.com/Tandemn-Labs/tdcp/resource-map/bindings/go/v1alpha1"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type snapshotService struct {
	rm.UnimplementedResourceMapServiceServer
	submitted chan *rm.ClusterResourceMap
	reader    client.Reader
}

func (s *snapshotService) SubmitClusterRM(
	ctx context.Context, request *rm.SubmitClusterRMRequest,
) (*rm.SubmitClusterRMResponse, error) {
	profile := &plannerv1alpha1.ClusterProfile{}
	if err := s.reader.Get(ctx, client.ObjectKey{Name: plannerv1alpha1.ClusterProfileName}, profile); err != nil {
		return nil, err
	}
	if uint64(profile.Status.LogicalCounter) != request.ClusterResourceMap.LogicalCounter {
		return nil, status.Error(codes.FailedPrecondition, "counter was not persisted before submission")
	}
	s.submitted <- proto.Clone(request.ClusterResourceMap).(*rm.ClusterResourceMap)
	return &rm.SubmitClusterRMResponse{}, nil
}

var _ = Describe("ClusterProfile and CRM reporting", func() {
	const crmTestName = "crm-test"
	var profile *plannerv1alpha1.ClusterProfile

	BeforeEach(func() {
		runtimeProfile := defaultProfile()
		profile = &plannerv1alpha1.ClusterProfile{
			Name: plannerv1alpha1.ClusterProfileName,
			Spec: plannerv1alpha1.ClusterProfileSpec{
				Cluster: plannerv1alpha1.ClusterIdentity{ClusterID: "test-cluster", Provider: "gcp"},
				InstalledComponents: []plannerv1alpha1.InstalledComponent{{
					Name: runtimeProfile.Spec.Framework, Version: runtimeProfile.Spec.Dynamo.RuntimeVersion,
				}},
				NodeDiscovery: plannerv1alpha1.NodeDiscoverySpec{
					Selector: metav1.LabelSelector{MatchLabels: map[string]string{crmTestName: "true"}},
				},
			},
		}
	})

	AfterEach(func() {
		Expect(client.IgnoreNotFound(k8sClient.Delete(ctx,
			&plannerv1alpha1.ClusterProfile{Name: plannerv1alpha1.ClusterProfileName}))).To(Succeed())
	})

	It("enforces singleton identity, required visibility and the provider block", func() {
		other := profile.DeepCopy()
		other.Name = "other"
		Expect(apierrors.IsInvalid(k8sClient.Create(ctx, other))).To(BeTrue())
		nul := profile.DeepCopy()
		nul.Spec.Cluster.ClusterID = "cluster\x00id"
		Expect(apierrors.IsInvalid(k8sClient.Create(ctx, nul))).To(BeTrue())
		wrongProvider := profile.DeepCopy()
		wrongProvider.Spec.Cluster.Provider = "aws"
		wrongProvider.Spec.GCP = &plannerv1alpha1.GCPDiscoverySpec{}
		Expect(apierrors.IsInvalid(k8sClient.Create(ctx, wrongProvider))).To(BeTrue())

		data, err := runtime.DefaultUnstructuredConverter.ToUnstructured(profile)
		Expect(err).NotTo(HaveOccurred())
		unstructured.RemoveNestedField(data, "spec", "node-discovery", "selector")
		raw := &unstructured.Unstructured{Object: data}
		raw.SetAPIVersion(plannerv1alpha1.SchemeGroupVersion.String())
		raw.SetKind("ClusterProfile")
		Expect(apierrors.IsInvalid(k8sClient.Create(ctx, raw))).To(BeTrue())

		Expect(k8sClient.Create(ctx, profile)).To(Succeed())
		profile.Spec.Cluster.ClusterID = "different-history"
		Expect(apierrors.IsInvalid(k8sClient.Update(ctx, profile))).To(BeTrue())
	})

	DescribeTable("rejects unsupported installed component names on create and update", func(name string) {
		invalid := profile.DeepCopy()
		invalid.Spec.InstalledComponents[0].Name = name
		Expect(apierrors.IsInvalid(k8sClient.Create(ctx, invalid))).To(BeTrue())

		Expect(k8sClient.Create(ctx, profile)).To(Succeed())
		profile.Spec.InstalledComponents[0].Name = name
		Expect(apierrors.IsInvalid(k8sClient.Update(ctx, profile))).To(BeTrue())
	},
		Entry("Dynamo shorthand", "dynamo"),
		Entry("unknown component", "unknown"),
	)

	It("collects with generated operator RBAC and persists the counter before gRPC submission", func() {
		const gpuKey = "nvidia.com/gpu"
		Expect(k8sClient.Create(ctx, profile)).To(Succeed())
		plan := &plannerv1alpha1.ClusterPlan{
			Name: crmTestName,
			Spec: plannerv1alpha1.ClusterPlanSpec{
				PlanID: 37, ClusterID: profile.Spec.Cluster.ClusterID, Ranks: []plannerv1alpha1.RankSpec{},
			},
		}
		Expect(k8sClient.Create(ctx, plan)).To(Succeed())
		DeferCleanup(func() { Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, plan))).To(Succeed()) })
		node := &corev1.Node{Name: "crm-test-node", Labels: map[string]string{
			crmTestName: "true", corev1.LabelInstanceTypeStable: "g2-standard-96",
			"cloud.google.com/gke-accelerator": "nvidia-l4",
			corev1.LabelTopologyZone:           "us-central1-a",
		}}
		Expect(k8sClient.Create(ctx, node)).To(Succeed())
		DeferCleanup(func() { Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, node))).To(Succeed()) })
		node.Status.Allocatable = corev1.ResourceList{gpuKey: resource.MustParse("8")}
		node.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
		Expect(k8sClient.Status().Update(ctx, node)).To(Succeed())
		pod := &corev1.Pod{Name: "crm-external", Namespace: testNamespace,
			Spec: corev1.PodSpec{NodeName: node.Name, Containers: []corev1.Container{{
				Name: "main", Image: "example.com/worker:test",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{gpuKey: resource.MustParse("2")},
					Limits:   corev1.ResourceList{gpuKey: resource.MustParse("2")},
				},
			}}},
		}
		Expect(k8sClient.Create(ctx, pod)).To(Succeed())
		DeferCleanup(func() {
			Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, pod, client.GracePeriodSeconds(0)))).To(Succeed())
		})
		Eventually(func(g Gomega) {
			cachedNode := &corev1.Node{}
			g.Expect(manager.GetCache().Get(ctx, client.ObjectKeyFromObject(node), cachedNode)).To(Succeed())
			g.Expect(cachedNode.Status.Conditions).NotTo(BeEmpty())
			g.Expect(manager.GetCache().Get(ctx, client.ObjectKeyFromObject(pod), &corev1.Pod{})).To(Succeed())
			g.Expect(manager.GetCache().Get(ctx, client.ObjectKeyFromObject(plan), &plannerv1alpha1.ClusterPlan{})).To(Succeed())
		}).Should(Succeed())

		listener := bufconn.Listen(1024 * 1024)
		service := &snapshotService{submitted: make(chan *rm.ClusterResourceMap, 1), reader: k8sClient}
		server := grpc.NewServer()
		rm.RegisterResourceMapServiceServer(server, service)
		serving := make(chan error, 1)
		go func() { serving <- server.Serve(listener) }()
		DeferCleanup(func() {
			server.Stop()
			Eventually(serving).Should(Receive(Succeed()))
		})
		connection, err := grpc.NewClient("passthrough:///crm-test",
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
				return listener.DialContext(ctx)
			}),
		)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func() { Expect(connection.Close()).To(Succeed()) })
		reporter := &resourcemap.Reporter{
			Client: manager.GetClient(), APIReader: manager.GetAPIReader(), Cache: manager.GetCache(),
			Submitter: rm.NewResourceMapServiceClient(connection),
		}
		Expect(reporter.Report(ctx)).To(Succeed())
		snapshot := <-service.submitted
		Expect(snapshot.Cluster.ClusterId).To(Equal(profile.Spec.Cluster.ClusterID))
		Expect(snapshot.CurrentTick).To(Equal(uint64(37)))
		Expect(snapshot.LogicalCounter).To(Equal(uint64(1)))
		Expect(snapshot.CollectedAt.CheckValid()).To(Succeed())
		Expect(snapshot.ApiResources).NotTo(BeEmpty())
		Expect(snapshot.CapacityPools).To(HaveLen(1))
		nodeType := snapshot.CapacityPools[0].NodeTypes[0]
		Expect(nodeType.TotalCount).To(Equal(uint32(1)))
		Expect(nodeType.InUse).To(HaveLen(1))
		Expect(nodeType.InUse[0].Zone).To(Equal("us-central1-a"))
		Expect(nodeType.InUse[0].Allocations[0].JobId).To(Equal("external"))
		Expect(nodeType.InUse[0].Allocations[0].AcceleratorCount).To(Equal(uint32(2)))
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(profile), profile)).To(Succeed())
		Expect(profile.Status.LogicalCounter).To(Equal(int64(1)))
		Expect(profile.Status.LastSubmittedAt).NotTo(BeNil())
		Expect(meta.IsStatusConditionTrue(profile.Status.Conditions, "Reporting")).To(BeTrue())
	})
})
