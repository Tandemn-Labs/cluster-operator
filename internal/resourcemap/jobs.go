package resourcemap

import (
	"context"
	"fmt"
	"slices"
	"strings"

	semver "github.com/Masterminds/semver/v3"
	plannerv1alpha1 "github.com/Tandemn-Labs/cluster-operator/api/v1alpha1"
	"github.com/Tandemn-Labs/cluster-operator/internal/inference"
	rm "github.com/Tandemn-Labs/tdcp/resource-map/bindings/go/v1alpha1"
	dynamov1beta1 "github.com/ai-dynamo/dynamo/deploy/operator/api/v1beta1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type rankKey struct{ jobID, rankID string }

type observedRank struct {
	state    *rm.RankState
	workload string
	status   *plannerv1alpha1.RankStatus
	chains   map[string]map[uint32]*corev1.Pod
}

func sourceRanks(plan *plannerv1alpha1.ClusterPlan) map[rankKey]*observedRank {
	ranks := make(map[rankKey]*observedRank)
	for i := range plan.Status.Ranks {
		status := &plan.Status.Ranks[i]
		if status.Resolution == nil {
			continue
		}
		resolution := status.Resolution
		rank := &observedRank{
			state:    &rm.RankState{RankId: status.RankID, Runtime: runtimeConfig(resolution.Profile)},
			workload: resolution.WorkloadType, status: status,
			chains: make(map[string]map[uint32]*corev1.Pod),
		}
		for _, requirement := range resolution.PodRequirements {
			rank.state.PodRequirements = append(rank.state.PodRequirements, &rm.PodRequirement{
				PoolId: requirement.PoolID, NodeTypeId: requirement.NodeTypeID, AcceleratorCount: requirement.AcceleratorCount,
			})
		}
		ranks[rankKey{status.JobID, status.RankID}] = rank
	}
	for _, spec := range plan.Spec.Ranks {
		key := rankKey{spec.JobID, spec.RankID}
		rank := ranks[key]
		if rank == nil {
			rank = &observedRank{
				state: &rm.RankState{RankId: spec.RankID, Runtime: &rm.RuntimeConfig{
					Framework: spec.Executors.Framework, Engine: spec.Executors.Engine, EngineVersion: spec.Executors.EngineVersion,
				}},
				workload: spec.Type, chains: make(map[string]map[uint32]*corev1.Pod),
			}
			adapter, err := inference.ForRank(spec)
			if err == nil {
				requirements, err := adapter.PodRequirements(spec)
				if err != nil {
					rank.state.Status = workloadStatus(rm.WorkloadPhase_WORKLOAD_PHASE_UNBOUND, "InvalidRank", err.Error())
				} else {
					for _, requirement := range requirements {
						rank.state.PodRequirements = append(rank.state.PodRequirements, &rm.PodRequirement{
							PoolId: requirement.PoolID, NodeTypeId: requirement.NodeTypeID, AcceleratorCount: requirement.AcceleratorCount,
						})
					}
				}
			} else {
				rank.state.Status = workloadStatus(rm.WorkloadPhase_WORKLOAD_PHASE_UNBOUND, "UnsupportedExecutor", err.Error())
			}
			ranks[key] = rank
		}
		if plan.DeletionTimestamp.IsZero() {
			rank.state.MinChains, rank.state.MaxChains = uint32(spec.MinChains), uint32(spec.MaxChains)
		}
	}
	return ranks
}

func (c *Collector) jobs(ctx context.Context, plan *plannerv1alpha1.ClusterPlan, pods []corev1.Pod) (
	[]*rm.JobState, map[types.UID]*rm.PodAllocation, error,
) {
	allocations := make(map[types.UID]*rm.PodAllocation)
	if plan == nil {
		return nil, allocations, nil
	}
	ranks := sourceRanks(plan)
	for i := range pods {
		pod := &pods[i]
		if !managedPod(pod, plan) {
			continue
		}
		count, err := podGPUs(pod)
		if err != nil {
			return nil, nil, err
		}
		if count == 0 {
			continue
		}
		key := rankKey{pod.Annotations[inference.JobIDAnnotation], pod.Annotations[inference.RankAnnotation]}
		rank := ranks[key]
		if rank == nil || len(rank.state.PodRequirements) == 0 {
			return nil, nil, fmt.Errorf("GPU pod %s/%s has no source rank requirements", pod.Namespace, pod.Name)
		}
		chainID, index, err := inference.DynamoPodIdentity(pod, len(rank.state.PodRequirements))
		if err != nil {
			return nil, nil, err
		}
		chain := rank.chains[chainID]
		if chain == nil {
			chain = make(map[uint32]*corev1.Pod)
			rank.chains[chainID] = chain
		}
		previous := chain[index]
		if previous == nil || (previous.DeletionTimestamp.IsZero() == pod.DeletionTimestamp.IsZero() &&
			previous.CreationTimestamp.Before(&pod.CreationTimestamp)) ||
			(pod.DeletionTimestamp.IsZero() && !previous.DeletionTimestamp.IsZero()) {
			chain[index] = pod
		}
		if !inference.PodIsTerminal(pod) && pod.Spec.NodeName != "" {
			allocations[pod.UID] = &rm.PodAllocation{
				JobId: key.jobID, RankId: key.rankID, ChainId: chainID, PodIndex: index, AcceleratorCount: count,
			}
		}
	}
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
		if err := c.rankHealth(ctx, plan, rank); err != nil {
			return nil, nil, err
		}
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
			return nil, nil, fmt.Errorf("job %s mixes online and batch ranks", key.jobID)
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
	return jobs, allocations, nil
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

func (c *Collector) rankHealth(ctx context.Context, plan *plannerv1alpha1.ClusterPlan, rank *observedRank) error {
	if rank.state.Status != nil {
		return nil
	}
	statuses := make([]*rm.WorkloadStatus, 0, len(rank.state.Chains))
	var running uint32
	for _, chain := range rank.state.Chains {
		statuses = append(statuses, chain.Status)
		if chain.Status.Phase == rm.WorkloadPhase_WORKLOAD_PHASE_RUNNING {
			running++
		}
	}
	rank.state.Status = summarizeStatuses(statuses)
	if running < rank.state.MinChains && rank.state.Status.Phase == rm.WorkloadPhase_WORKLOAD_PHASE_RUNNING {
		rank.state.Status = workloadStatus(rm.WorkloadPhase_WORKLOAD_PHASE_UNBOUND, "BelowMinimum", "Fewer chains are running than min-chains")
	}
	if rank.status == nil {
		if rank.state.Status.Phase != rm.WorkloadPhase_WORKLOAD_PHASE_FAILED {
			rank.state.Status = workloadStatus(rm.WorkloadPhase_WORKLOAD_PHASE_UNBOUND, "UnresolvedRank", "Rank execution has not been resolved")
		}
		return nil
	}
	if condition := meta.FindStatusCondition(rank.status.Conditions, plannerv1alpha1.ConditionApplied); condition != nil && condition.Status == metav1.ConditionFalse {
		phase := rank.state.Status.Phase
		if phase == rm.WorkloadPhase_WORKLOAD_PHASE_RUNNING {
			phase = rm.WorkloadPhase_WORKLOAD_PHASE_STARTING
		}
		rank.state.Status = workloadStatus(phase, condition.Reason, condition.Message)
	}
	for _, reference := range rank.status.Resources {
		if reference.Kind != "DynamoGraphDeployment" {
			continue
		}
		dgd := &dynamov1beta1.DynamoGraphDeployment{}
		if err := c.Reader.Get(ctx, client.ObjectKey{Namespace: reference.Namespace, Name: reference.Name}, dgd); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return fmt.Errorf("read DGD %s/%s: %w", reference.Namespace, reference.Name, err)
		}
		if !metav1.IsControlledBy(dgd, plan) {
			return fmt.Errorf("DGD %s/%s is not owned by the source ClusterPlan", dgd.Namespace, dgd.Name)
		}
		readiness := (inference.Dynamo{}).Readiness([]inference.Resource{{Key: reference.Key, Object: dgd}})
		if readiness.Status != metav1.ConditionTrue && rank.state.Status.Phase == rm.WorkloadPhase_WORKLOAD_PHASE_RUNNING {
			rank.state.Status = workloadStatus(rm.WorkloadPhase_WORKLOAD_PHASE_STARTING, readiness.Reason, readiness.Message)
		}
	}
	return nil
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
	if !pod.DeletionTimestamp.IsZero() {
		return workloadStatus(rm.WorkloadPhase_WORKLOAD_PHASE_STARTING, "Draining", "Pod is terminating")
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
