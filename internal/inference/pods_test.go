package inference

import (
	"math"
	"testing"

	corev1 "k8s.io/api/core/v1"
)

func TestDynamoPodIdentity(t *testing.T) {
	const workers = "workers"
	for _, tc := range []struct {
		name, want string
		count      int
		index      uint32
		labels     map[string]string
		valid      bool
	}{
		{name: "single", want: "pod-uid", count: 1, valid: true},
		{name: "lws", want: "lws/workers/3", count: 2, index: 1, valid: true, labels: map[string]string{
			"leaderworkerset.sigs.k8s.io/name": workers, "leaderworkerset.sigs.k8s.io/group-index": "3",
			"leaderworkerset.sigs.k8s.io/worker-index": "1",
		}},
		{name: "grove", want: "grove/workers/4", count: 2, index: 1, valid: true, labels: map[string]string{
			"grove.io/podcliquescalinggroup": workers, "grove.io/podcliquescalinggroup-replica-index": "4",
			"grove.io/podcliquescalinggroup-pod-index": "1",
		}},
		{name: "missing grouping", count: 2},
		{name: "invalid index", count: 2, labels: map[string]string{
			"leaderworkerset.sigs.k8s.io/name": workers, "leaderworkerset.sigs.k8s.io/group-index": "3",
			"leaderworkerset.sigs.k8s.io/worker-index": "2",
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := &corev1.Pod{Name: "pod", UID: "pod-uid", Labels: tc.labels}
			id, index, err := DynamoPodIdentity(pod, tc.count)
			if (err == nil) != tc.valid || (tc.valid && (id != tc.want || index != tc.index)) {
				t.Fatalf("identity: got %q/%d, err=%v", id, index, err)
			}
		})
	}
}

func TestDynamoFootprintRejectsUnrepresentableShapes(t *testing.T) {
	rank := testRank()
	rank.Parallelism.TP, rank.Parallelism.PP = math.MaxInt32, math.MaxInt32
	if _, err := (Dynamo{}).PodRequirements(rank); err == nil {
		t.Fatal("per-pod uint32 overflow must be rejected")
	}
	rank.Parallelism.SameNode = false
	if _, err := (Dynamo{}).PodRequirements(rank); err == nil {
		t.Fatal("unbounded materialization of pod requirements must be rejected")
	}
}
