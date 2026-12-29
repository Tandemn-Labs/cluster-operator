package resourcemap

import (
	"fmt"
	"slices"
	"strings"

	semver "github.com/Masterminds/semver/v3"
	plannerv1alpha1 "github.com/Tandemn-Labs/cluster-operator/api/v1alpha1"
	"github.com/Tandemn-Labs/cluster-operator/internal/inference"
	rm "github.com/Tandemn-Labs/tdcp/resource-map/bindings/go/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type rankKey struct{ jobID, rankID string }

type observedRank struct {
	state    *rm.RankState
	workload string
	status   *plannerv1alpha1.RankStatus
	chains   map[string]map[uint32]*corev1.Pod
}

// Loop through both ClusterPlan status and spec to create the `observedRank` object for each rank
// If in status, use the resolved information
// If in spec, find the adapter and use that to derive PodRequirement
func sourceRanks(plan *plannerv1alpha1.ClusterPlan) map[rankKey]*observedRank {
	if plan == nil {
		return nil
	}

	// Loop through all ranks in ClusterPlan.Status
	ranks := make(map[rankKey]*observedRank, len(plan.Spec.Ranks))
	unresolved := make(map[rankKey]*plannerv1alpha1.RankStatus) // Ranks where execution profile is not resolved yet
	for i := range plan.Status.Ranks {
		rankStatus := &plan.Status.Ranks[i]
		key := rankKey{rankStatus.JobID, rankStatus.RankID}
		if rankStatus.Resolution == nil {
			unresolved[key] = rankStatus
			continue
		}
		resolution := rankStatus.Resolution
		ranks[key] = &observedRank{
			state: &rm.RankState{
				RankId: rankStatus.RankID, Runtime: runtimeConfig(resolution.Profile),
				PodRequirements: podRequirements(resolution.PodRequirements),
			},
			workload: resolution.WorkloadType, status: rankStatus,
			chains: make(map[string]map[uint32]*corev1.Pod),
		}
	}

	// Loop through all ranks in ClusterPlan.Spec
	// If a specific rank is `ranks` is not populated by prev
	for _, spec := range plan.Spec.Ranks {
		key := rankKey{spec.JobID, spec.RankID}
		rank := ranks[key]
		if rank == nil {
			rank = &observedRank{
				state: &rm.RankState{RankId: spec.RankID, Runtime: &rm.RuntimeConfig{
					Framework: spec.Executors.Framework, Engine: spec.Executors.Engine, EngineVersion: spec.Executors.EngineVersion,
				}},
				workload: spec.Type, status: unresolved[key], chains: make(map[string]map[uint32]*corev1.Pod),
			}
			adapter, err := inference.ForRank(spec)
			if err != nil {
				rank.state.Status = workloadStatus(rm.WorkloadPhase_WORKLOAD_PHASE_UNBOUND, "UnsupportedExecutor", err.Error())
			} else if requirements, err := adapter.PodRequirements(spec); err != nil {
				rank.state.Status = workloadStatus(rm.WorkloadPhase_WORKLOAD_PHASE_UNBOUND, "InvalidRank", err.Error())
			} else {
				rank.state.PodRequirements = podRequirements(requirements)
			}
			ranks[key] = rank
		}
		if plan.DeletionTimestamp.IsZero() {
			rank.state.MinChains, rank.state.MaxChains = uint32(spec.MinChains), uint32(spec.MaxChains)
		}
	}
	return ranks
}

// Translates between ClusterPlan's PodRequirement and CRM's PodRequirement
func podRequirements(source []plannerv1alpha1.PodRequirement) []*rm.PodRequirement {
	output := make([]*rm.PodRequirement, len(source))
	for i, pod := range source {
		output[i] = &rm.PodRequirement{
			PoolId: pod.PoolID, NodeTypeId: pod.NodeTypeID, AcceleratorCount: pod.AcceleratorCount,
		}
	}
	return output
}

func buildJobs(ranks map[rankKey]*observedRank, readiness map[rankKey]metav1.Condition) ([]*rm.JobState, error) {
	jobByID := make(map[string]*rm.JobState)
	var jobs []*rm.JobState
	for key, rank := range ranks {
		for chainID, observed := range rank.chains {
			chain := &rm.ChainState{ChainId: chainID}
			for index, pod := range observed {
				chain.Pods = append(chain.Pods, &rm.PodState{PodIndex: index, Status: podStatus(pod)})
			}
			slices.SortFunc(chain.Pods, func(a, b *rm.PodState) int { return int(a.PodIndex) - int(b.PodIndex) })
			chain.Status = summarizePods(chain.Pods)
			if len(chain.Pods) < len(rank.state.PodRequirements) && chain.Status.Phase != rm.WorkloadPhase_WORKLOAD_PHASE_FAILED {
				chain.Status = workloadStatus(rm.WorkloadPhase_WORKLOAD_PHASE_UNBOUND, "IncompleteChain", "Some chain pods do not exist")
			}
			rank.state.Chains = append(rank.state.Chains, chain)
		}
		slices.SortFunc(rank.state.Chains, func(a, b *rm.ChainState) int { return strings.Compare(a.ChainId, b.ChainId) })
		rank.state.Status = rankHealth(rank, readiness[key])
		job := jobByID[key.jobID]
		kind := rm.WorkloadKind_WORKLOAD_KIND_ONLINE
		if rank.workload == "batch" {
			kind = rm.WorkloadKind_WORKLOAD_KIND_BATCH
		}
		if job == nil {
			job = &rm.JobState{JobId: key.jobID, WorkloadKind: kind}
			jobByID[key.jobID] = job
			jobs = append(jobs, job)
		} else if job.WorkloadKind != kind {
			return nil, fmt.Errorf("job %s mixes online and batch ranks", key.jobID)
		}
		job.Ranks = append(job.Ranks, rank.state)
	}
	for _, job := range jobs {
		slices.SortFunc(job.Ranks, func(a, b *rm.RankState) int { return strings.Compare(a.RankId, b.RankId) })
		statuses := make([]*rm.WorkloadStatus, 0, len(job.Ranks))
		for _, rank := range job.Ranks {
			statuses = append(statuses, rank.Status)
		}
		job.Status = summarizeStatuses(statuses)
	}
	slices.SortFunc(jobs, func(a, b *rm.JobState) int { return strings.Compare(a.JobId, b.JobId) })
	return jobs, nil
}

func runtimeConfig(profile plannerv1alpha1.InferenceProfileSpec) *rm.RuntimeConfig {
	result := &rm.RuntimeConfig{Framework: profile.Framework, Engine: profile.Engine, EngineVersion: profile.EngineVersion}
	if profile.Dynamo != nil {
		result.FrameworkVersion = profile.Dynamo.RuntimeVersion
		if result.FrameworkVersion == "" {
			image, _, _ := strings.Cut(strings.TrimSpace(profile.Dynamo.Worker.Image), "@")
			if index := strings.LastIndex(image, ":"); index > strings.LastIndex(image, "/") {
				tag := strings.TrimPrefix(strings.TrimPrefix(strings.TrimSpace(image[index+1:]), "v"), "V")
				if version, err := semver.StrictNewVersion(tag); err == nil {
					result.FrameworkVersion = fmt.Sprintf("%d.%d.%d", version.Major(), version.Minor(), version.Patch())
				}
			}
		}
	}
	return result
}

func rankHealth(rank *observedRank, readiness metav1.Condition) *rm.WorkloadStatus {
	statuses := make([]*rm.WorkloadStatus, 0, len(rank.state.Chains))
	var running uint32
	for _, chain := range rank.state.Chains {
		statuses = append(statuses, chain.Status)
		if chain.Status.Phase == rm.WorkloadPhase_WORKLOAD_PHASE_RUNNING {
			running++
		}
	}
	status := summarizeStatuses(statuses)
	if running < rank.state.MinChains && status.Phase == rm.WorkloadPhase_WORKLOAD_PHASE_RUNNING {
		status = workloadStatus(rm.WorkloadPhase_WORKLOAD_PHASE_UNBOUND, "BelowMinimum", "Fewer chains are running than min-chains")
	}
	if rank.status != nil {
		condition := meta.FindStatusCondition(rank.status.Conditions, plannerv1alpha1.ConditionApplied)
		if condition != nil && condition.Status == metav1.ConditionFalse {
			phase := status.Phase
			if phase == rm.WorkloadPhase_WORKLOAD_PHASE_RUNNING {
				phase = rm.WorkloadPhase_WORKLOAD_PHASE_STARTING
			}
			return workloadStatus(phase, condition.Reason, condition.Message)
		}
	}
	if rank.state.Status != nil {
		return rank.state.Status
	}
	if (rank.status == nil || rank.status.Resolution == nil) && status.Phase != rm.WorkloadPhase_WORKLOAD_PHASE_FAILED {
		return workloadStatus(rm.WorkloadPhase_WORKLOAD_PHASE_UNBOUND, "UnresolvedRank", "Rank execution has not been resolved")
	}
	if readiness.Status != "" && readiness.Status != metav1.ConditionTrue && status.Phase == rm.WorkloadPhase_WORKLOAD_PHASE_RUNNING {
		return workloadStatus(rm.WorkloadPhase_WORKLOAD_PHASE_STARTING, readiness.Reason, readiness.Message)
	}
	return status
}

func podStatus(pod *corev1.Pod) *rm.WorkloadStatus {
	if pod.Spec.NodeName == "" {
		for _, condition := range pod.Status.Conditions {
			if condition.Type == corev1.PodScheduled && condition.Status != corev1.ConditionTrue {
				return workloadStatus(rm.WorkloadPhase_WORKLOAD_PHASE_UNBOUND, condition.Reason, condition.Message)
			}
		}
		return workloadStatus(rm.WorkloadPhase_WORKLOAD_PHASE_UNBOUND, "Unbound", "Pod is not bound to a node")
	}
	if pod.Status.Phase == corev1.PodFailed {
		return workloadStatus(rm.WorkloadPhase_WORKLOAD_PHASE_FAILED, pod.Status.Reason, pod.Status.Message)
	}
	for _, status := range append(slices.Clone(pod.Status.InitContainerStatuses), pod.Status.ContainerStatuses...) {
		if status.State.Waiting != nil {
			switch status.State.Waiting.Reason {
			case "CrashLoopBackOff", "ImagePullBackOff", "ErrImagePull", "CreateContainerConfigError", "CreateContainerError":
				return workloadStatus(rm.WorkloadPhase_WORKLOAD_PHASE_FAILED, status.State.Waiting.Reason, status.State.Waiting.Message)
			}
		}
	}
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady {
			if condition.Status == corev1.ConditionTrue {
				return workloadStatus(rm.WorkloadPhase_WORKLOAD_PHASE_RUNNING, "Ready", "")
			}
			return workloadStatus(rm.WorkloadPhase_WORKLOAD_PHASE_STARTING, condition.Reason, condition.Message)
		}
	}
	return workloadStatus(rm.WorkloadPhase_WORKLOAD_PHASE_STARTING, "Starting", "Pod is bound but not ready")
}

func workloadStatus(phase rm.WorkloadPhase, reason, message string) *rm.WorkloadStatus {
	return &rm.WorkloadStatus{Phase: phase, Reason: reason, Message: message}
}

func summarizePods(pods []*rm.PodState) *rm.WorkloadStatus {
	statuses := make([]*rm.WorkloadStatus, 0, len(pods))
	for _, pod := range pods {
		statuses = append(statuses, pod.Status)
	}
	return summarizeStatuses(statuses)
}

func summarizeStatuses(statuses []*rm.WorkloadStatus) *rm.WorkloadStatus {
	if len(statuses) == 0 {
		return workloadStatus(rm.WorkloadPhase_WORKLOAD_PHASE_UNBOUND, "NoChains", "No existing chain pods")
	}
	for _, phase := range []rm.WorkloadPhase{
		rm.WorkloadPhase_WORKLOAD_PHASE_FAILED, rm.WorkloadPhase_WORKLOAD_PHASE_UNBOUND,
		rm.WorkloadPhase_WORKLOAD_PHASE_STARTING,
	} {
		for _, status := range statuses {
			if status.Phase == phase {
				return workloadStatus(status.Phase, status.Reason, status.Message)
			}
		}
	}
	return workloadStatus(rm.WorkloadPhase_WORKLOAD_PHASE_RUNNING, "Ready", "")
}
