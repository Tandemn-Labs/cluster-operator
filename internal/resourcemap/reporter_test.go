package resourcemap

import (
	"context"
	"errors"
	"testing"
	"time"

	plannerv1alpha1 "github.com/Tandemn-Labs/cluster-operator/api/v1alpha1"
	rm "github.com/Tandemn-Labs/tdcp/resource-map/bindings/go/v1alpha1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type testCache struct {
	client.Reader
	cache.Informers
}

func (f fixture) reporter(submitter rm.ResourceMapServiceClient) *Reporter {
	return &Reporter{Client: f.client, APIReader: f.client, Cache: testCache{Reader: f.client}, Submitter: submitter}
}

type recordingSubmitter struct {
	rm.ResourceMapServiceClient
	snapshots []*rm.ClusterResourceMap
	err       error
	kube      client.Reader
}

func (s *recordingSubmitter) SubmitClusterRM(
	ctx context.Context, request *rm.SubmitClusterRMRequest, _ ...grpc.CallOption,
) (*rm.SubmitClusterRMResponse, error) {
	if _, ok := ctx.Deadline(); !ok {
		return nil, errors.New("submission requires a deadline")
	}
	if s.kube != nil {
		profile := &plannerv1alpha1.ClusterProfile{}
		if err := s.kube.Get(ctx, client.ObjectKey{Name: plannerv1alpha1.ClusterProfileName}, profile); err != nil {
			return nil, err
		}
		if uint64(profile.Status.LogicalCounter) != request.ClusterResourceMap.LogicalCounter {
			return nil, errors.New("counter was not persisted before submission")
		}
	}
	s.snapshots = append(s.snapshots, proto.Clone(request.ClusterResourceMap).(*rm.ClusterResourceMap))
	return &rm.SubmitClusterRMResponse{}, s.err
}

func TestReporterPersistsCounterAcrossFailuresAndRestarts(t *testing.T) {
	f := newFixture(t, true)
	submitter := &recordingSubmitter{kube: f.client, err: status.Error(codes.Unavailable, "acknowledgement lost")}
	reporter := f.reporter(submitter)
	if err := reporter.Report(t.Context()); status.Code(err) != codes.Unavailable {
		t.Fatalf("expected submission failure: %v", err)
	}
	profile := &plannerv1alpha1.ClusterProfile{}
	if err := f.client.Get(t.Context(), client.ObjectKeyFromObject(f.profile), profile); err != nil {
		t.Fatal(err)
	}
	if profile.Status.LogicalCounter != 1 || profile.Status.CurrentTick != 7 || profile.Status.LastSubmittedAt != nil ||
		!meta.IsStatusConditionFalse(profile.Status.Conditions, "Reporting") {
		t.Fatalf("failure state was not durable: %v", profile.Status)
	}
	submitter.err = nil
	restarted := f.reporter(submitter)
	if err := restarted.Report(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(submitter.snapshots) != 2 || submitter.snapshots[1].LogicalCounter != 2 {
		t.Fatalf("restart reused a counter: %v", submitter.snapshots)
	}
	if err := f.client.Get(t.Context(), client.ObjectKeyFromObject(f.profile), profile); err != nil {
		t.Fatal(err)
	}
	if profile.Status.LastSubmittedAt == nil || !meta.IsStatusConditionTrue(profile.Status.Conditions, "Reporting") {
		t.Fatalf("successful submission was not recorded: %v", profile.Status)
	}
	if err := restarted.Report(t.Context()); err != nil {
		t.Fatal(err)
	}
	if submitter.snapshots[2].LogicalCounter != 3 {
		t.Fatal("unchanged capacity must still produce a fresh heartbeat snapshot")
	}
}

type failedStatusClient struct{ client.Client }
type failedStatusWriter struct{ client.SubResourceWriter }

func (c failedStatusClient) Status() client.SubResourceWriter {
	return failedStatusWriter{c.Client.Status()}
}

func (failedStatusWriter) Patch(context.Context, client.Object, client.Patch, ...client.SubResourcePatchOption) error {
	return errRead
}

func TestCounterPersistenceFailurePreventsSubmission(t *testing.T) {
	f := newFixture(t, true)
	submitter := &recordingSubmitter{}
	reporter := f.reporter(submitter)
	reporter.Client = failedStatusClient{f.client}
	if err := reporter.Report(t.Context()); !errors.Is(err, errRead) || len(submitter.snapshots) != 0 {
		t.Fatalf("failed counter checkpoint must prevent submission: err=%v snapshots=%d", err, len(submitter.snapshots))
	}
}

type failedListReader struct{ client.Reader }

func (failedListReader) List(context.Context, client.ObjectList, ...client.ListOption) error {
	return errRead
}

func TestCollectionFailureDoesNotSubmitEmptyReplacement(t *testing.T) {
	f := newFixture(t, true)
	submitter := &recordingSubmitter{}
	reporter := f.reporter(submitter)
	reporter.Cache = testCache{Reader: failedListReader{}}
	if err := reporter.Report(t.Context()); !errors.Is(err, errRead) || len(submitter.snapshots) != 0 {
		t.Fatalf("failed collection should not replace capacity: err=%v snapshots=%d", err, len(submitter.snapshots))
	}
}

func TestCounterAllocationRejectsReplacedProfile(t *testing.T) {
	f := newFixture(t, true)
	old := f.profile.DeepCopy()
	old.UID = "old-profile"
	reporter := f.reporter(nil)
	if _, err := reporter.reserveCounter(t.Context(), old, 7); err == nil {
		t.Fatal("a replaced profile must not reuse a collected snapshot's identity")
	}
}

func TestReportingIntervalAndLeaderElection(t *testing.T) {
	if ReportInterval.String() != "1m0s" {
		t.Fatal("reporting interval must be one minute")
	}
	if !(&Reporter{}).NeedLeaderElection() {
		t.Fatal("only the leader may publish snapshots")
	}
}

func TestCurrentTickDoesNotRegressAfterPlanRemoval(t *testing.T) {
	f := newFixture(t, true)
	f.profile.Status.CurrentTick = 11
	if err := f.client.Status().Update(t.Context(), f.profile); err != nil {
		t.Fatal(err)
	}
	if err := f.client.Delete(t.Context(), f.plan); err != nil {
		t.Fatal(err)
	}
	submitter := &recordingSubmitter{}
	reporter := f.reporter(submitter)
	if err := reporter.Report(t.Context()); err != nil {
		t.Fatal(err)
	}
	if submitter.snapshots[0].CurrentTick != 11 || len(submitter.snapshots[0].Jobs) != 0 {
		t.Fatalf("unexpected tick after removal: %v", submitter.snapshots[0])
	}
}

func TestCounterExhaustionDoesNotWrap(t *testing.T) {
	f := newFixture(t, true)
	f.profile.Status.LogicalCounter = 1<<63 - 1
	if err := f.client.Status().Update(t.Context(), f.profile); err != nil {
		t.Fatal(err)
	}
	reporter := f.reporter(nil)
	if _, err := reporter.reserveCounter(t.Context(), f.profile, 7); err == nil {
		t.Fatal("counter overflow should be rejected")
	}
}

func TestFailurePreservesLastSuccessfulSubmissionTime(t *testing.T) {
	f := newFixture(t, true)
	now := metav1.NewTime(time.Now().Truncate(time.Second))
	f.profile.Status.LastSubmittedAt = &now
	if err := f.client.Status().Update(t.Context(), f.profile); err != nil {
		t.Fatal(err)
	}
	submitter := &recordingSubmitter{err: errors.New("offline")}
	reporter := f.reporter(submitter)
	if err := reporter.Report(t.Context()); err == nil {
		t.Fatal("expected submission error")
	}
	if err := f.client.Get(t.Context(), client.ObjectKeyFromObject(f.profile), f.profile); err != nil {
		t.Fatal(err)
	}
	if !f.profile.Status.LastSubmittedAt.Equal(&now) {
		t.Fatal("failed reporting must not refresh successful-submission time")
	}
}
