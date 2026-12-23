/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package inference

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"

	plannerv1alpha1 "github.com/Tandemn-Labs/cluster-operator/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	PlanUIDLabel    = "planner.tandemn.com/clusterplan-uid"
	JobIDAnnotation = "planner.tandemn.com/job-id"
	RankAnnotation  = "planner.tandemn.com/rank-id"
)

// Resource is a namespaced resource with a stable adapter-local key.
type Resource struct {
	Key    string
	Object client.Object
}

// Adapter renders and converges the resources of one rank without Kubernetes I/O.
// min-chains = max-chains imply a fixed chain count, mainly used for batch execution.
type Adapter interface {
	DefaultProfileName() string
	// PodRequirements describes one chain using the same topology as Build.
	PodRequirements(plannerv1alpha1.RankSpec) ([]plannerv1alpha1.PodRequirement, error)
	// Build returns resources in apply order; keys and kinds must stay stable for a resolved rank.
	Build(*plannerv1alpha1.ClusterPlan, plannerv1alpha1.RankSpec, *plannerv1alpha1.InferenceProfileSpec) ([]Resource, error)
	// ReconcileResource repairs live execution/scaling fields in memory, preserving externally managed state.
	// It must not mutate desired. The controller reconciles desired metadata and persists changes.
	ReconcileResource(live, desired client.Object, rank plannerv1alpha1.RankSpec) (changed bool, err error)
	// Readiness supplies Status, Reason and Message; the controller supplies the ClusterPlan generation.
	Readiness([]Resource) metav1.Condition
}

// ForRank selects the implementation of the requested executor.
func ForRank(rank plannerv1alpha1.RankSpec) (Adapter, error) {
	if rank.Type != "online" || rank.Executors.Framework != "nvidia-dynamo" || rank.Executors.Engine != "vllm" {
		return nil, fmt.Errorf("unsupported executor: type=%q framework=%q engine=%q",
			rank.Type, rank.Executors.Framework, rank.Executors.Engine)
	}
	return Dynamo{}, nil
}

// ResourceName remains stable across plan revisions and supports arbitrary job/rank IDs.
func ResourceName(plan *plannerv1alpha1.ClusterPlan, rank plannerv1alpha1.RankSpec) string {
	identity, _ := json.Marshal([]string{string(plan.UID), rank.JobID, rank.RankID})
	hash := sha256.Sum256(identity)
	return fmt.Sprintf("rank-%x", hash[:16])
}

// ExecutionHash excludes only min/max chains replica bounds, which can be changed from plan to plan
func ExecutionHash(rank plannerv1alpha1.RankSpec) string {
	rank.MinChains = 0
	rank.MaxChains = 0
	data, _ := json.Marshal(rank)
	return fmt.Sprintf("%x", sha256.Sum256(data))
}

// MatchesExecutor checks the profile's declared compatibility.
func MatchesExecutor(profile plannerv1alpha1.InferenceProfileSpec, executor plannerv1alpha1.ExecutorSpec) bool {
	return profile.Framework == executor.Framework && profile.Engine == executor.Engine &&
		profile.EngineVersion == executor.EngineVersion
}
