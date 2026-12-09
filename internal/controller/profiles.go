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

package controller

import (
	"context"
	"fmt"

	plannerv1alpha1 "github.com/Tandemn-Labs/cluster-operator/api/v1alpha1"
	"github.com/Tandemn-Labs/cluster-operator/internal/inference"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

const executorIndex = "clusterplan.executors"

// Configuration errors wait for a plan/profile update; API failures use the workqueue's backoff.
type configurationError struct{ error }

// Function to resolve the profile to use.
// Matches a non-default profile that matches execution (framework + engine + engine version) plus single match only
// If nothing found, return default profile
func (r *ClusterPlanReconciler) resolveProfile(
	ctx context.Context, executor plannerv1alpha1.ExecutorSpec, defaultName string,
) (*plannerv1alpha1.InferenceProfile, error) {
	var profiles plannerv1alpha1.InferenceProfileList
	// This choice is frozen, so read current profiles rather than a potentially stale informer snapshot.
	if err := r.APIReader.List(ctx, &profiles, client.InNamespace(r.WorkloadNamespace)); err != nil {
		return nil, err
	}

	// Searches for not-default profile where execution matches (framework + engine + engine version)
	// Fails if more than one match, else return the single match
	var selected *plannerv1alpha1.InferenceProfile
	for i := range profiles.Items {
		profile := &profiles.Items[i]
		if profile.Name == defaultName || !profile.DeletionTimestamp.IsZero() ||
			!inference.MatchesExecutor(profile.Spec, executor) {
			continue
		}
		if selected != nil {
			return nil, &configurationError{fmt.Errorf("multiple custom profiles match executor %s",
				executorKey(executor.Framework, executor.Engine, executor.EngineVersion))}
		}
		selected = profile
	}
	if selected != nil {
		return selected, nil
	}

	// If no custom profile found, return default
	profile := &plannerv1alpha1.InferenceProfile{}
	key := types.NamespacedName{Namespace: r.WorkloadNamespace, Name: defaultName}
	if err := r.APIReader.Get(ctx, key, profile); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, &configurationError{fmt.Errorf("default InferenceProfile %s is missing", key)}
		}
		return nil, err
	}
	if !profile.DeletionTimestamp.IsZero() || !inference.MatchesExecutor(profile.Spec, executor) {
		return nil, &configurationError{fmt.Errorf("default InferenceProfile %s is terminating or incompatible with executor %s",
			key, executorKey(executor.Framework, executor.Engine, executor.EngineVersion))}
	}
	return profile, nil
}

func executorKey(framework, engine, version string) string {
	return framework + "/" + engine + "/" + version
}

func planExecutorKeys(object client.Object) []string {
	plan := object.(*plannerv1alpha1.ClusterPlan)
	seen := make(map[string]bool)
	keys := make([]string, 0, len(plan.Spec.Ranks))
	for _, rank := range plan.Spec.Ranks {
		key := executorKey(rank.Executors.Framework, rank.Executors.Engine, rank.Executors.EngineVersion)
		if !seen[key] {
			keys = append(keys, key)
			seen[key] = true
		}
	}
	return keys
}

func (r *ClusterPlanReconciler) plansForProfile(ctx context.Context, object client.Object) []ctrl.Request {
	profile := object.(*plannerv1alpha1.InferenceProfile)
	if profile.Namespace != r.WorkloadNamespace {
		return nil
	}
	var plans plannerv1alpha1.ClusterPlanList
	if err := r.List(ctx, &plans, client.MatchingFields{
		executorIndex: executorKey(profile.Spec.Framework, profile.Spec.Engine, profile.Spec.EngineVersion),
	}); err != nil {
		logf.FromContext(ctx).Error(err, "Unable to enqueue ClusterPlans for profile change")
		return nil
	}
	requests := make([]ctrl.Request, 0, len(plans.Items))
	for _, plan := range plans.Items {
		requests = append(requests, ctrl.Request{Name: plan.Name})
	}
	return requests
}
