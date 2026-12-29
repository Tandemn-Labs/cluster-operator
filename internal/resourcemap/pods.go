package resourcemap

import (
	"cmp"
	"fmt"

	plannerv1alpha1 "github.com/Tandemn-Labs/cluster-operator/api/v1alpha1"
	"github.com/Tandemn-Labs/cluster-operator/internal/inference"
	"github.com/Tandemn-Labs/cluster-operator/internal/kube"
	rm "github.com/Tandemn-Labs/tdcp/resource-map/bindings/go/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	podresources "k8s.io/component-helpers/resource"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	gpuRequestIndex = "pod.requestsGPU"
	gpuRequested    = "true"
)

// Keep the informer index cheap; compute the effective scheduling request at collection time.
func gpuPodKeys(obj client.Object) []string {
	pod := obj.(*corev1.Pod)
	for _, containers := range [][]corev1.Container{pod.Spec.Containers, pod.Spec.InitContainers} {
		for i := range containers {
			if q := containers[i].Resources.Requests[kube.NVIDIAGPUResource]; !q.IsZero() {
				return []string{gpuRequested}
			}
		}
	}
	if q := pod.Spec.Overhead[kube.NVIDIAGPUResource]; !q.IsZero() {
		return []string{gpuRequested}
	}
	return nil
}

func podGPUs(pod *corev1.Pod) (uint32, error) {
	requests := podresources.PodRequests(pod, podresources.PodResourcesOptions{})
	count, err := wholeGPUs(requests[kube.NVIDIAGPUResource])
	if err != nil {
		return 0, fmt.Errorf("pod %s/%s: %w", pod.Namespace, pod.Name, err)
	}
	return count, nil
}

func podRank(pod *corev1.Pod, plan *plannerv1alpha1.ClusterPlan) (rankKey, bool) {
	if plan == nil || pod.Labels[inference.PlanUIDLabel] != string(plan.UID) {
		return rankKey{}, false
	}
	key := rankKey{pod.Annotations[inference.JobIDAnnotation], pod.Annotations[inference.RankAnnotation]}
	return key, key.jobID != "" && key.rankID != ""
}

func observePods(
	plan *plannerv1alpha1.ClusterPlan, pods []corev1.Pod, ranks map[rankKey]*observedRank, nodes map[string]*observedNode,
) error {
	for i := range pods {
		pod := &pods[i]
		// Koi treats GPUs as released at the deletion request, even during the grace period.
		if !pod.DeletionTimestamp.IsZero() {
			continue
		}
		key, managed := podRank(pod, plan)
		rank := ranks[key]
		node := nodes[pod.Spec.NodeName]
		terminal := inference.PodIsTerminal(pod)
		// Terminal Pods may outlive the source rank that supplied their identity.
		if (terminal && rank == nil) || (!managed && node == nil) {
			continue
		}
		count, err := podGPUs(pod)
		if err != nil {
			return err
		}
		if count == 0 {
			continue
		}

		if !managed {
			node.allocate(externalAllocation(count))
			continue
		}
		if rank == nil || len(rank.state.PodRequirements) == 0 {
			return fmt.Errorf("GPU pod %s/%s has no source rank requirements", pod.Namespace, pod.Name)
		}
		chainID, index, err := inference.DynamoPodIdentity(pod, len(rank.state.PodRequirements))
		if err != nil {
			return err
		}
		chain := rank.chains[chainID]
		if chain == nil {
			chain = make(map[uint32]*corev1.Pod)
			rank.chains[chainID] = chain
		}
		if previous := chain[index]; previous != nil {
			// A retained failure describes the slot only until a live replacement exists.
			if !inference.PodIsTerminal(previous) {
				if !terminal {
					return fmt.Errorf("active pods %s/%s and %s/%s share chain %q index %d",
						previous.Namespace, previous.Name, pod.Namespace, pod.Name, chainID, index)
				}
				continue
			}
			if terminal && cmp.Or(previous.CreationTimestamp.Compare(pod.CreationTimestamp.Time),
				cmp.Compare(previous.UID, pod.UID)) > 0 {
				continue
			}
		}
		chain[index] = pod
		if node == nil || terminal {
			continue
		}
		node.hasTandemn = true
		node.allocate(&rm.PodAllocation{
			JobId: key.jobID, RankId: key.rankID, ChainId: chainID, PodIndex: index, AcceleratorCount: count,
		})
	}
	return nil
}
