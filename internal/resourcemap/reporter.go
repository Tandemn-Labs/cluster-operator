package resourcemap

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	plannerv1alpha1 "github.com/Tandemn-Labs/cluster-operator/api/v1alpha1"
	rm "github.com/Tandemn-Labs/tdcp/resource-map/bindings/go/v1alpha1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

const ReportInterval = time.Minute

// Reporter submits fresh complete snapshots; failures leave reconciliation running.
type Reporter struct {
	Client    client.Client
	APIReader client.Reader
	Cache     cache.Cache
	Submitter rm.ResourceMapServiceClient
}

// +kubebuilder:rbac:groups=planner.tandemn.com,resources=clusterprofiles,verbs=get;list;watch
// +kubebuilder:rbac:groups=planner.tandemn.com,resources=clusterprofiles/status,verbs=get;patch;update

func (*Reporter) NeedLeaderElection() bool { return true }

// Called by the manager. Waits for cache to sync and then call Report() periodically
func (r *Reporter) Start(ctx context.Context) error {
	if !r.Cache.WaitForCacheSync(ctx) {
		return nil
	}
	ticker := time.NewTicker(ReportInterval)
	defer ticker.Stop()
	for {
		attemptCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		err := r.Report(attemptCtx)
		cancel()
		if err != nil && ctx.Err() == nil {
			log.FromContext(ctx).Error(err, "Resource map reporting failed")
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

func (r *Reporter) Report(ctx context.Context) error {
	profile := &plannerv1alpha1.ClusterProfile{}
	key := client.ObjectKey{Name: plannerv1alpha1.ClusterProfileName}
	if err := r.APIReader.Get(ctx, key, profile); err != nil {
		return fmt.Errorf("read ClusterProfile/default: %w", err)
	}
	if !profile.DeletionTimestamp.IsZero() {
		return fmt.Errorf("ClusterProfile/default is terminating; preserve its counter before replacement")
	}

	// Main snapshot collection happens here!
	snapshot, reportErr := (&Collector{Cache: r.Cache, APIReader: r.APIReader}).Collect(ctx, profile)
	if reportErr == nil {
		snapshot.LogicalCounter, reportErr = r.reserveCounter(ctx, profile, snapshot.CurrentTick)
	}

	// Actually calls the resource-map service endpoint SubmitClusterRM
	if reportErr == nil {
		submitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		_, reportErr = r.Submitter.SubmitClusterRM(submitCtx, &rm.SubmitClusterRMRequest{ClusterResourceMap: snapshot})
		cancel()
	}
	statusErr := r.recordOutcome(ctx, profile, reportErr)
	return errors.Join(reportErr, statusErr)
}

// Updates the status of ClusterProfile to increment the logical counter
// Also overwrites the Status.CurrentTick field
func (r *Reporter) reserveCounter(ctx context.Context, observed *plannerv1alpha1.ClusterProfile, tick uint64) (uint64, error) {
	var counter uint64
	err := retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		current := &plannerv1alpha1.ClusterProfile{}
		if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(observed), current); err != nil {
			return err
		}
		if current.UID != observed.UID || !current.DeletionTimestamp.IsZero() {
			return fmt.Errorf("ClusterProfile identity changed during collection")
		}
		if current.Status.LogicalCounter == math.MaxInt64 {
			return fmt.Errorf("resource map logical counter is exhausted")
		}
		before := current.DeepCopy()
		current.Status.LogicalCounter++
		current.Status.CurrentTick = int64(tick)
		if err := r.Client.Status().Patch(ctx, current,
			client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})); err != nil {
			return err
		}
		counter = uint64(current.Status.LogicalCounter)
		return nil
	})
	return counter, err
}

// Updates the Status of the ClusterProfile - Condition.Type = Reporting and also LastSubmittedAt
// Adds the LastSubmitedAt if no reportErr was passed in. Else put the error in the Condition message
func (r *Reporter) recordOutcome(ctx context.Context, observed *plannerv1alpha1.ClusterProfile, reportErr error) error {
	return retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		current := &plannerv1alpha1.ClusterProfile{}
		if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(observed), current); err != nil {
			return err
		}
		if current.UID != observed.UID {
			return fmt.Errorf("ClusterProfile identity changed during submission")
		}
		before := current.DeepCopy()
		condition := metav1.Condition{
			Type: "Reporting", Status: metav1.ConditionTrue, ObservedGeneration: observed.Generation,
			Reason: "Submitted", Message: "Resource map snapshot submitted",
		}
		if reportErr != nil {
			condition.Status, condition.Reason, condition.Message = metav1.ConditionFalse, "ReportFailed", reportErr.Error()
		} else {
			now := metav1.Now()
			current.Status.LastSubmittedAt = &now
		}
		meta.SetStatusCondition(&current.Status.Conditions, condition)
		return r.Client.Status().Patch(ctx, current,
			client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}))
	})
}
