package inference

import (
	"fmt"
	"strconv"

	corev1 "k8s.io/api/core/v1"
)

// PodBelongsToRank uses the identity propagated through every component's pod template.
func PodBelongsToRank(pod *corev1.Pod, planUID, jobID, rankID string) bool {
	return pod.Labels[PlanUIDLabel] == planUID &&
		pod.Annotations[JobIDAnnotation] == jobID && pod.Annotations[RankAnnotation] == rankID
}

// DynamoPodIdentity reads provider-owned grouping metadata, never replica targets.
func DynamoPodIdentity(pod *corev1.Pod, requirementCount int) (string, uint32, error) {
	if requirementCount == 1 {
		if pod.UID == "" {
			return "", 0, fmt.Errorf("pod %s/%s has no UID", pod.Namespace, pod.Name)
		}
		return string(pod.UID), 0, nil
	}

	// These label contracts match LWS v0.10.0 and Grove API v0.2.0-beta1.
	const lwsPrefix = "leaderworkerset.sigs.k8s.io/"
	var chainID, indexText string
	if set := pod.Labels[lwsPrefix+"name"]; set != "" {
		group := pod.Labels[lwsPrefix+"group-index"]
		if group == "" {
			return "", 0, fmt.Errorf("LWS pod %s/%s has no group index", pod.Namespace, pod.Name)
		}
		chainID = "lws/" + set + "/" + group
		indexText = pod.Labels[lwsPrefix+"worker-index"]
	} else if group := pod.Labels["grove.io/podcliquescalinggroup"]; group != "" {
		replica := pod.Labels["grove.io/podcliquescalinggroup-replica-index"]
		if replica == "" {
			return "", 0, fmt.Errorf("grove pod %s/%s has no scaling-group replica index", pod.Namespace, pod.Name)
		}
		chainID = "grove/" + group + "/" + replica
		indexText = pod.Labels["grove.io/podcliquescalinggroup-pod-index"]
	} else {
		return "", 0, fmt.Errorf("cannot identify multi-pod chain for %s/%s", pod.Namespace, pod.Name)
	}
	index, err := strconv.ParseUint(indexText, 10, 32)
	if err != nil || index >= uint64(requirementCount) {
		return "", 0, fmt.Errorf("pod %s/%s has invalid chain pod index %q", pod.Namespace, pod.Name, indexText)
	}
	return chainID, uint32(index), nil
}

func PodIsTerminal(pod *corev1.Pod) bool {
	return pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed
}
