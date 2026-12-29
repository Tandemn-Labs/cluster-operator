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
	"encoding/json"
	"os"
	"path/filepath"

	plannerv1alpha1 "github.com/Tandemn-Labs/cluster-operator/api/v1alpha1"
	"github.com/Tandemn-Labs/cluster-operator/internal/inference"
	"github.com/Tandemn-Labs/cluster-operator/internal/kube"
	dynamov1beta1 "github.com/ai-dynamo/dynamo/deploy/operator/api/v1beta1"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"
)

const (
	testEngineVersion = "0.33.0"
	testReadyReason   = "TestReady"
)

var _ = Describe("ClusterPlan reconciliation", func() {
	var plan *plannerv1alpha1.ClusterPlan
	var profiles []*plannerv1alpha1.InferenceProfile

	BeforeEach(func() {
		profile := defaultProfile()
		Expect(k8sClient.Create(ctx, profile)).To(Succeed())
		profiles = []*plannerv1alpha1.InferenceProfile{profile}
		plan = &plannerv1alpha1.ClusterPlan{
			GenerateName: "plan-",
			Spec: plannerv1alpha1.ClusterPlanSpec{
				PlanID: 1, ClusterID: "test-cluster",
				Ranks: []plannerv1alpha1.RankSpec{controllerRank("single", true)},
			},
		}
	})

	AfterEach(func() {
		if plan.Name != "" {
			Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, plan))).To(Succeed())
			// envtest does not run Kubernetes garbage collection.
			Expect(k8sClient.DeleteAllOf(ctx, &dynamov1beta1.DynamoGraphDeployment{},
				client.InNamespace(testNamespace),
				client.MatchingLabels{inference.PlanUIDLabel: string(plan.UID)})).To(Succeed())
		}
		for _, profile := range profiles {
			Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, profile))).To(Succeed())
		}
	})

	It("creates both layouts and reports readiness only for the current DGD generation", func() {
		plan.Spec.Ranks = append(plan.Spec.Ranks, controllerRank("multi", false))
		Expect(k8sClient.Create(ctx, plan)).To(Succeed())
		waitPlanCondition(plan, "Applied", metav1.ConditionTrue)

		single := getDeployment(plan, plan.Spec.Ranks[0])
		multi := getDeployment(plan, plan.Spec.Ranks[1])
		Expect(plan.Status.Ranks[0].Resources).To(HaveLen(1))
		Expect(plan.Status.Ranks[0].Resources[0].APIVersion).To(Equal("nvidia.com/v1beta1"))
		Expect(metav1.IsControlledBy(single, plan)).To(BeTrue())
		Expect(single.GetComponentByName("worker").Multinode).To(BeNil())
		Expect(multi.GetComponentByName("worker").Multinode.NodeCount).To(Equal(int32(2)))
		Expect(*multi.GetComponentByName("worker").Replicas).To(Equal(int32(1)))
		for _, dgd := range []*dynamov1beta1.DynamoGraphDeployment{single, multi} {
			Expect(dgd.Spec.Components).To(HaveLen(3))
			Expect(dgd.GetComponentByName("planner").ComponentType).To(Equal(dynamov1beta1.ComponentTypePlanner))
			Expect(*dgd.GetComponentByName("planner").Replicas).To(Equal(int32(1)))
			Expect(dgd.GetComponentByName("worker").ScalingAdapter).NotTo(BeNil())
			Expect(plannerConfig(dgd)["min_endpoint"]).To(Equal(float64(1)))
			Expect(plannerConfig(dgd)["max_gpu_budget"]).To(Equal(float64(20)))
			Expect(dgd.GetComponentByName("worker").PodTemplate.Spec.NodeSelector[corev1.LabelInstanceTypeStable]).
				To(Equal("gpu-instance"))
			dgd.Status.State = dynamov1beta1.DGDStateSuccessful
			dgd.Status.Conditions = []metav1.Condition{{
				Type: plannerv1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: testReadyReason,
				Message: "test readiness", LastTransitionTime: metav1.Now(), ObservedGeneration: dgd.Generation,
			}}
			Expect(k8sClient.Status().Update(ctx, dgd)).To(Succeed())
		}
		waitPlanCondition(plan, "Ready", metav1.ConditionFalse)
		for _, rank := range plan.Spec.Ranks {
			dgd := getDeployment(plan, rank)
			dgd.Status.ObservedGeneration = dgd.Generation
			Expect(k8sClient.Status().Update(ctx, dgd)).To(Succeed())
		}
		waitPlanCondition(plan, "Ready", metav1.ConditionTrue)
	})

	It("uses rank-derived planner bounds and preserves autoscaled worker replicas across plan revisions", func() {
		Expect(k8sClient.Create(ctx, plan)).To(Succeed())
		waitPlanCondition(plan, "Applied", metav1.ConditionTrue)
		before := getDeployment(plan, plan.Spec.Ranks[0])
		autoscaled := before.DeepCopy()
		worker := autoscaled.GetComponentByName("worker")
		worker.Replicas = new(int32(4))
		Expect(k8sClient.Patch(ctx, autoscaled, client.MergeFrom(before))).To(Succeed())
		before = autoscaled
		updatePlan(plan, func(p *plannerv1alpha1.ClusterPlan) {
			p.Spec.PlanID++
		})
		waitPlanCondition(plan, "Applied", metav1.ConditionTrue)
		unchanged := getDeployment(plan, plan.Spec.Ranks[0])
		Expect(unchanged.ResourceVersion).To(Equal(before.ResourceVersion))

		for _, bounds := range []struct {
			minChains int32
			maxChains int32
			gpuBudget float64
		}{
			{3, 5, 20},
			{3, 6, 24},
			{2, 2, 8},
		} {
			updatePlan(plan, func(p *plannerv1alpha1.ClusterPlan) {
				p.Spec.PlanID++
				p.Spec.Ranks[0].MinChains = bounds.minChains
				p.Spec.Ranks[0].MaxChains = bounds.maxChains
			})
			waitPlanCondition(plan, "Applied", metav1.ConditionTrue)
			updated := getDeployment(plan, plan.Spec.Ranks[0])
			config := plannerConfig(before)
			config["min_endpoint"] = float64(bounds.minChains)
			config["max_gpu_budget"] = bounds.gpuBudget
			Expect(plannerConfig(updated)).To(Equal(config))
			expected := before.DeepCopy()
			expected.GetComponentByName("planner").PodTemplate.Spec.Containers[0].Args =
				updated.GetComponentByName("planner").PodTemplate.Spec.Containers[0].Args
			Expect(updated.UID).To(Equal(before.UID))
			Expect(equality.Semantic.DeepEqual(updated.Spec, expected.Spec)).To(BeTrue())
		}
	})

	It("repairs live drift through resource watches and retains downstream failure diagnostics", func() {
		profile := profiles[0]
		profile.Spec.ResourceMetadata.Labels = map[string]string{"team": "inference"}
		profile.Spec.Dynamo.Frontend.Env = []corev1.EnvVar{{
			Name: "LOCAL_NAMESPACE", ValueFrom: &corev1.EnvVarSource{
				FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.namespace"},
			},
		}}
		profile.Spec.Dynamo.Worker.Env = []corev1.EnvVar{{
			Name: "MODEL_ACCESS", ValueFrom: &corev1.EnvVarSource{
				SecretKeyRef: &corev1.SecretKeySelector{Name: "access", Key: "token"},
			},
		}}
		Expect(k8sClient.Update(ctx, profile)).To(Succeed())
		Expect(k8sClient.Create(ctx, plan)).To(Succeed())
		waitPlanCondition(plan, "Applied", metav1.ConditionTrue)
		before := getDeployment(plan, plan.Spec.Ranks[0])
		autoscaled := before.DeepCopy()
		autoscaled.GetComponentByName("worker").Replicas = new(int32(4))
		Expect(k8sClient.Patch(ctx, autoscaled, client.MergeFrom(before))).To(Succeed())
		autoscaled.Status.ObservedGeneration = autoscaled.Generation
		autoscaled.Status.State = dynamov1beta1.DGDStateSuccessful
		autoscaled.Status.Conditions = []metav1.Condition{{
			Type: plannerv1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: testReadyReason, Message: "Ready",
			ObservedGeneration: autoscaled.Generation, LastTransitionTime: metav1.Now(),
		}}
		Expect(k8sClient.Status().Update(ctx, autoscaled)).To(Succeed())
		waitPlanCondition(plan, "Ready", metav1.ConditionTrue)

		drifted := autoscaled.DeepCopy()
		worker := drifted.GetComponentByName("worker")
		worker.Multinode = &dynamov1beta1.MultinodeSpec{NodeCount: 3}
		worker.PodTemplate.Spec.NodeSelector[corev1.LabelInstanceTypeStable] = "wrong-instance"
		main := &worker.PodTemplate.Spec.Containers[0]
		main.Image = "example.com/wrong:1.7.0"
		main.Args = []string{"--model", "wrong/model"}
		main.Resources.Requests[kube.NVIDIAGPUResource] = resource.MustParse("1")
		main.Resources.Limits[kube.NVIDIAGPUResource] = resource.MustParse("1")
		main.Env = nil
		drifted.GetComponentByName("planner").PodTemplate.Spec.Containers[0].Args[1] = "{"
		drifted.Labels["team"] = "wrong"
		drifted.Annotations[inference.RankAnnotation] = "wrong-rank"
		drifted.Annotations["nvidia.com/dynamo-operator-origin-version"] = "1.7.0"
		Expect(k8sClient.Patch(ctx, drifted, client.MergeFrom(autoscaled))).To(Succeed())

		Eventually(func(g Gomega) {
			repaired := getDeployment(plan, plan.Spec.Ranks[0])
			g.Expect(repaired.UID).To(Equal(autoscaled.UID))
			g.Expect(equality.Semantic.DeepEqual(repaired.Spec, autoscaled.Spec)).To(BeTrue())
			g.Expect(repaired.Labels["team"]).To(Equal("inference"))
			g.Expect(repaired.Annotations[inference.RankAnnotation]).To(Equal(plan.Spec.Ranks[0].RankID))
			g.Expect(repaired.Annotations["nvidia.com/dynamo-operator-origin-version"]).To(Equal("1.7.0"))
		}).Should(Succeed())
		waitPlanCondition(plan, "Ready", metav1.ConditionFalse)
		Expect(meta.FindStatusCondition(plan.Status.Ranks[0].Conditions, "Ready").Status).To(Equal(metav1.ConditionUnknown))

		repaired := getDeployment(plan, plan.Spec.Ranks[0])
		repaired.Status.Conditions = []metav1.Condition{{
			Type: plannerv1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: "InsufficientCapacity", Message: "No GPU capacity",
			ObservedGeneration: repaired.Generation, LastTransitionTime: metav1.Now(),
		}}
		Expect(k8sClient.Status().Update(ctx, repaired)).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(plan), plan)).To(Succeed())
			condition := meta.FindStatusCondition(plan.Status.Ranks[0].Conditions, "Ready")
			g.Expect(condition.Reason).To(Equal("InsufficientCapacity"))
			g.Expect(condition.Message).To(Equal("No GPU capacity"))
		}).Should(Succeed())
		repaired.Status.ObservedGeneration = repaired.Generation
		repaired.Status.Conditions[0].Status = metav1.ConditionTrue
		repaired.Status.Conditions[0].Reason = testReadyReason
		Expect(k8sClient.Status().Update(ctx, repaired)).To(Succeed())
		waitPlanCondition(plan, "Ready", metav1.ConditionTrue)
		updatePlan(plan, func(p *plannerv1alpha1.ClusterPlan) { p.Spec.PlanID++ })
		waitPlanCondition(plan, "Ready", metav1.ConditionTrue)
		Expect(getDeployment(plan, plan.Spec.Ranks[0]).ResourceVersion).To(Equal(repaired.ResourceVersion))
	})

	It("rejects a zero-chain Dynamo minimum before applying ranks and recovers after correction", func() {
		plan.Spec.Ranks[0].MinChains = 0
		Expect(k8sClient.Create(ctx, plan)).To(Succeed())
		waitPlanCondition(plan, "Applied", metav1.ConditionFalse)
		Expect(meta.FindStatusCondition(plan.Status.Conditions, "Applied").Message).
			To(ContainSubstring("1 <= min-chains <= max-chains"))
		Expect(plan.Status.Ranks).To(HaveLen(1))
		Expect(plan.Status.Ranks[0].Resolution).To(BeNil())
		Expect(meta.FindStatusCondition(plan.Status.Ranks[0].Conditions, "Applied").Reason).To(Equal("BuildFailed"))
		var deployments dynamov1beta1.DynamoGraphDeploymentList
		Expect(k8sClient.List(ctx, &deployments, client.MatchingLabels{
			inference.PlanUIDLabel: string(plan.UID),
		})).To(Succeed())
		Expect(deployments.Items).To(BeEmpty())
		updatePlan(plan, func(p *plannerv1alpha1.ClusterPlan) {
			p.Spec.Ranks[0].MinChains = 1
		})
		waitPlanCondition(plan, "Applied", metav1.ConditionTrue)
	})

	It("retains resolved profiles across edits, new ranks and DGD recreation", func() {
		Expect(k8sClient.Create(ctx, plan)).To(Succeed())
		waitPlanCondition(plan, "Applied", metav1.ConditionTrue)
		before := getDeployment(plan, plan.Spec.Ranks[0])
		profile := &plannerv1alpha1.InferenceProfile{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(profiles[0]), profile)).To(Succeed())
		profile.Spec.Dynamo.Worker.Image = "example.com/custom-vllm:patched"
		profile.Spec.Dynamo.Planner.Image = "example.com/custom-planner:patched"
		Expect(k8sClient.Update(ctx, profile)).To(Succeed())
		updatePlan(plan, func(p *plannerv1alpha1.ClusterPlan) {
			p.Spec.PlanID++
			p.Spec.Ranks = append(p.Spec.Ranks, controllerRank("new-rank", true))
		})
		waitPlanCondition(plan, "Applied", metav1.ConditionTrue)
		newDGD := getDeployment(plan, plan.Spec.Ranks[1])
		Expect(newDGD.GetComponentByName("worker").PodTemplate.Spec.Containers[0].Image).
			To(Equal(profile.Spec.Dynamo.Worker.Image))
		Expect(newDGD.GetComponentByName("planner").PodTemplate.Spec.Containers[0].Image).
			To(Equal(profile.Spec.Dynamo.Planner.Image))
		retained := getDeployment(plan, plan.Spec.Ranks[0])
		Expect(retained.ResourceVersion).To(Equal(before.ResourceVersion))

		Expect(k8sClient.Delete(ctx, retained)).To(Succeed())
		Eventually(func(g Gomega) {
			var recreated dynamov1beta1.DynamoGraphDeployment
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(before), &recreated)).To(Succeed())
			g.Expect(recreated.UID).NotTo(Equal(before.UID))
			g.Expect(equality.Semantic.DeepEqual(recreated.Spec, before.Spec)).To(BeTrue())
		}).Should(Succeed())
	})

	It("selects a custom profile and recovers from ambiguity through the profile watch", func() {
		for _, name := range []string{"custom-one", "custom-two"} {
			profile := defaultProfile()
			profile.Name = name
			profile.Spec.Dynamo.Worker.Image = "example.com/" + name + ":custom"
			Expect(k8sClient.Create(ctx, profile)).To(Succeed())
			profiles = append(profiles, profile)
		}
		Expect(k8sClient.Create(ctx, plan)).To(Succeed())
		waitPlanCondition(plan, "Applied", metav1.ConditionFalse)
		Expect(plan.Status.Ranks).To(HaveLen(1))
		Expect(plan.Status.Ranks[0].Resolution).To(BeNil())
		Expect(meta.FindStatusCondition(plan.Status.Conditions, "Applied").Message).
			To(ContainSubstring("multiple custom profiles"))
		Expect(k8sClient.Delete(ctx, profiles[2])).To(Succeed())
		waitPlanCondition(plan, "Applied", metav1.ConditionTrue)
		dgd := getDeployment(plan, plan.Spec.Ranks[0])
		Expect(dgd.GetComponentByName("worker").PodTemplate.Spec.Containers[0].Image).
			To(Equal(profiles[1].Spec.Dynamo.Worker.Image))
		Expect(plan.Status.Ranks[0].Resolution.ProfileName).To(Equal("custom-one"))
	})

	It("waits for a missing default profile to be installed", func() {
		Expect(k8sClient.Delete(ctx, profiles[0])).To(Succeed())
		Expect(k8sClient.Create(ctx, plan)).To(Succeed())
		waitPlanCondition(plan, "Applied", metav1.ConditionFalse)
		Expect(meta.FindStatusCondition(plan.Status.Conditions, "Applied").Message).To(ContainSubstring("missing"))
		Expect(plan.Status.Ranks).To(HaveLen(1))
		Expect(plan.Status.Ranks[0].Resolution).To(BeNil())
		Expect(plan.Status.Ranks[0].Resources).To(BeEmpty())
		Expect(meta.FindStatusCondition(plan.Status.Ranks[0].Conditions, "Applied").Reason).To(Equal("ProfileResolutionFailed"))
		profile := defaultProfile()
		Expect(k8sClient.Create(ctx, profile)).To(Succeed())
		waitPlanCondition(plan, "Applied", metav1.ConditionTrue)
	})

	It("rejects incompatible defaults and recovers when the plan is corrected", func() {
		plan.Spec.Ranks[0].Executors.EngineVersion = "0.34"
		Expect(k8sClient.Create(ctx, plan)).To(Succeed())
		waitPlanCondition(plan, "Applied", metav1.ConditionFalse)
		Expect(meta.FindStatusCondition(plan.Status.Conditions, "Applied").Message).To(ContainSubstring("incompatible"))
		updatePlan(plan, func(p *plannerv1alpha1.ClusterPlan) {
			p.Spec.Ranks[0].Executors.EngineVersion = testEngineVersion
		})
		waitPlanCondition(plan, "Applied", metav1.ConditionTrue)
	})

	DescribeTable("rejects changing execution configuration under an existing rank identity", func(change func(*plannerv1alpha1.RankSpec)) {
		Expect(k8sClient.Create(ctx, plan)).To(Succeed())
		waitPlanCondition(plan, "Applied", metav1.ConditionTrue)
		before := getDeployment(plan, plan.Spec.Ranks[0])
		updatePlan(plan, func(p *plannerv1alpha1.ClusterPlan) {
			p.Spec.PlanID++
			change(&p.Spec.Ranks[0])
		})
		waitPlanCondition(plan, "Applied", metav1.ConditionFalse)
		Expect(meta.FindStatusCondition(plan.Status.Conditions, "Applied").Message).To(ContainSubstring("new rank-id"))
		Expect(getDeployment(plan, plan.Spec.Ranks[0]).ResourceVersion).To(Equal(before.ResourceVersion))
	},
		Entry("model", func(rank *plannerv1alpha1.RankSpec) { rank.Model = "another/model" }),
		Entry("pool", func(rank *plannerv1alpha1.RankSpec) { rank.PoolID = "another-pool" }),
	)

	It("scales valid ranks and deletes removed ranks even when another rank fails validation", func() {
		plan.Spec.Ranks = append(plan.Spec.Ranks, controllerRank("retained", true))
		Expect(k8sClient.Create(ctx, plan)).To(Succeed())
		waitPlanCondition(plan, "Applied", metav1.ConditionTrue)
		old := getDeployment(plan, plan.Spec.Ranks[0])
		retained := getDeployment(plan, plan.Spec.Ranks[1])
		updatePlan(plan, func(p *plannerv1alpha1.ClusterPlan) {
			kept := p.Spec.Ranks[1]
			kept.MinChains = 2
			unsupported := controllerRank("batch", true)
			unsupported.Type = "batch"
			p.Spec.Ranks = []plannerv1alpha1.RankSpec{unsupported, kept}
		})
		waitPlanCondition(plan, "Applied", metav1.ConditionFalse)
		Expect(plan.Status.Ranks[0].Resolution).To(BeNil())
		Expect(meta.FindStatusCondition(plan.Status.Ranks[0].Conditions, "Applied").Reason).To(Equal("UnsupportedExecutor"))
		Expect(meta.IsStatusConditionTrue(plan.Status.Ranks[1].Conditions, "Applied")).To(BeTrue())
		updated := getDeployment(plan, plan.Spec.Ranks[1])
		Expect(updated.UID).To(Equal(retained.UID))
		Expect(plannerConfig(updated)["min_endpoint"]).To(Equal(float64(2)))
		Eventually(func() bool {
			return apierrors.IsNotFound(k8sClient.Get(ctx, client.ObjectKeyFromObject(old), &dynamov1beta1.DynamoGraphDeployment{}))
		}).Should(BeTrue())
		updatePlan(plan, func(p *plannerv1alpha1.ClusterPlan) {
			p.Spec.Ranks[0].Type = "online"
		})
		waitPlanCondition(plan, "Applied", metav1.ConditionTrue)
	})

	It("never adopts a collision, independently prunes removed ranks, then recovers", func() {
		Expect(k8sClient.Create(ctx, plan)).To(Succeed())
		waitPlanCondition(plan, "Applied", metav1.ConditionTrue)
		old := getDeployment(plan, plan.Spec.Ranks[0])
		replacement := controllerRank("replacement", true)
		resources, err := (inference.Dynamo{}).Build(plan, replacement, &profiles[0].Spec)
		Expect(err).NotTo(HaveOccurred())
		collision := resources[0].Object
		collision.SetNamespace(testNamespace)
		Expect(k8sClient.Create(ctx, collision)).To(Succeed())
		updatePlan(plan, func(p *plannerv1alpha1.ClusterPlan) {
			p.Spec.Ranks = []plannerv1alpha1.RankSpec{replacement}
		})
		waitPlanCondition(plan, "Applied", metav1.ConditionFalse)
		var existing dynamov1beta1.DynamoGraphDeployment
		Eventually(func() bool {
			return apierrors.IsNotFound(k8sClient.Get(ctx, client.ObjectKeyFromObject(old), &existing))
		}).Should(BeTrue())
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(collision), &existing)).To(Succeed())
		Expect(existing.OwnerReferences).To(BeEmpty())
		Expect(k8sClient.Delete(ctx, collision)).To(Succeed())
		waitPlanCondition(plan, "Applied", metav1.ConditionTrue)
		Eventually(func() bool {
			return apierrors.IsNotFound(k8sClient.Get(ctx, client.ObjectKeyFromObject(old), &existing))
		}).Should(BeTrue())

		managed := getDeployment(plan, replacement)
		foreign := managed.DeepCopy()
		foreign.ObjectMeta = metav1.ObjectMeta{Name: plan.Name + "-foreign", Namespace: testNamespace}
		Expect(k8sClient.Create(ctx, foreign)).To(Succeed())
		DeferCleanup(func() {
			Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, foreign))).To(Succeed())
		})
		updatePlan(plan, func(p *plannerv1alpha1.ClusterPlan) {
			p.Spec.Ranks = []plannerv1alpha1.RankSpec{}
		})
		waitPlanCondition(plan, "Applied", metav1.ConditionTrue)
		Eventually(func() bool {
			return apierrors.IsNotFound(k8sClient.Get(ctx, client.ObjectKeyFromObject(managed), &existing))
		}).Should(BeTrue())
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(foreign), &existing)).To(Succeed())
		waitPlanCondition(plan, "Ready", metav1.ConditionTrue)
		Expect(plan.Status.Ranks).To(BeEmpty())
	})

	It("enforces the profile union, planner image and multinode PP constraint at admission", func() {
		invalidProfile := defaultProfile()
		invalidProfile.Name = "invalid"
		invalidProfile.Spec.Dynamo = nil
		Expect(apierrors.IsInvalid(k8sClient.Create(ctx, invalidProfile))).To(BeTrue())
		invalidProfile.Spec.Dynamo = defaultProfile().Spec.Dynamo
		invalidProfile.Spec.Dynamo.Planner.Image = ""
		Expect(apierrors.IsInvalid(k8sClient.Create(ctx, invalidProfile))).To(BeTrue())
		plan.Spec.Ranks[0].Parallelism = plannerv1alpha1.ParallelismSpec{TP: 1, PP: 1, SameNode: false}
		Expect(apierrors.IsInvalid(k8sClient.Create(ctx, plan))).To(BeTrue())
	})
})

func plannerConfig(dgd *dynamov1beta1.DynamoGraphDeployment) map[string]any {
	var config map[string]any
	data := dgd.GetComponentByName("planner").PodTemplate.Spec.Containers[0].Args[1]
	ExpectWithOffset(1, json.Unmarshal([]byte(data), &config)).To(Succeed())
	return config
}

func defaultProfile() *plannerv1alpha1.InferenceProfile {
	data, err := os.ReadFile(filepath.Join("..", "..", "config", "profiles", "default-dynamo-vllm.yaml"))
	ExpectWithOffset(1, err).NotTo(HaveOccurred())
	profile := &plannerv1alpha1.InferenceProfile{}
	ExpectWithOffset(1, yaml.UnmarshalStrict(data, profile)).To(Succeed())
	return profile
}

func controllerRank(id string, sameNode bool) plannerv1alpha1.RankSpec {
	return plannerv1alpha1.RankSpec{
		Type: "online", JobID: "job", RankID: id, PoolID: "pool",
		NodeTypeID: "gpu-instance", Model: "Qwen/Qwen3-0.6B", MinChains: 1, MaxChains: 5,
		Parallelism: plannerv1alpha1.ParallelismSpec{TP: 2, PP: 2, SameNode: sameNode},
		Executors: plannerv1alpha1.ExecutorSpec{
			Engine: "vllm", EngineVersion: testEngineVersion, Framework: "nvidia-dynamo",
		},
	}
}

func waitPlanCondition(plan *plannerv1alpha1.ClusterPlan, conditionType string, status metav1.ConditionStatus) {
	EventuallyWithOffset(1, func(g Gomega) {
		g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(plan), plan)).To(Succeed())
		condition := meta.FindStatusCondition(plan.Status.Conditions, conditionType)
		g.Expect(condition).NotTo(BeNil())
		g.Expect(condition.ObservedGeneration).To(Equal(plan.Generation))
		g.Expect(condition.Status).To(Equal(status), "%s", condition.Message)
	}).Should(Succeed())
}

func getDeployment(plan *plannerv1alpha1.ClusterPlan, rank plannerv1alpha1.RankSpec) *dynamov1beta1.DynamoGraphDeployment {
	deployment := &dynamov1beta1.DynamoGraphDeployment{}
	key := client.ObjectKey{Namespace: testNamespace, Name: inference.ResourceName(plan, rank)}
	ExpectWithOffset(1, k8sClient.Get(ctx, key, deployment)).To(Succeed())
	return deployment
}

func updatePlan(plan *plannerv1alpha1.ClusterPlan, change func(*plannerv1alpha1.ClusterPlan)) {
	EventuallyWithOffset(1, func() error {
		if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(plan), plan); err != nil {
			return err
		}
		change(plan)
		return k8sClient.Update(ctx, plan)
	}).Should(Succeed())
}
