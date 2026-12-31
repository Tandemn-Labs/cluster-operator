//go:build e2e

package e2e

import (
	"os/exec"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/Tandemn-Labs/cluster-operator/test/utils"
)

var _ = Describe("Helm chart", func() {
	It("installs from the package and preserves cluster state through upgrade and uninstall", func() {
		const chart = "dist/cluster-operator-" + chartVersion + ".tgz"
		const managerNS, workloadNS = "tandemn-system", "inference"
		const plan, profile = "clusterplan/clusterplan-sample", "clusterprofile/default"

		run := func(command string, args ...string) string {
			GinkgoHelper()
			output, err := utils.Run(exec.Command(command, args...))
			Expect(err).NotTo(HaveOccurred())
			return output
		}

		By("installing the operator and CRDs into a fresh cluster with a separate workload namespace")
		run("make", "chart-package", "VERSION="+chartVersion)
		run("kubectl", "create", "namespace", workloadNS)
		DeferCleanup(func() {
			_, _ = utils.Run(exec.Command("helm", "uninstall", "operator", "-n", managerNS, "--ignore-not-found"))
			_, _ = utils.Run(exec.Command("kubectl", "delete", "-f", "charts/cluster-operator/crds"))
			_, _ = utils.Run(exec.Command("kubectl", "delete", "namespace", managerNS, workloadNS))
		})
		run("helm", "install", "operator", chart, "-n", managerNS, "--create-namespace", "--wait",
			"--set-string", "image.repository="+managerRepository,
			"--set-string", "resourceMapEndpoint="+testResourceMapEndpoint,
			"--set-string", "workloadNamespace="+workloadNS)
		run("kubectl", "get", "inferenceprofile/default-dynamo-vllm", "-n", workloadNS)

		By("resolving the default profile and creating a DGD")
		run("kubectl", "apply", "-f", "test/e2e/testdata")
		run("kubectl", "wait", "--for=condition=Applied", plan, "--timeout=90s")
		dgd := "dgd/" + run("kubectl", "get", plan, "-o", "jsonpath={.status.ranks[0].resources[0].name}")
		uid := func(resource string) string {
			return run("kubectl", "get", resource, "-n", workloadNS, "-o", "jsonpath={.metadata.uid}")
		}
		planUID, profileUID, dgdUID := uid(plan), uid(profile), uid(dgd)

		By("rolling the manager and waiting for the reporter to observe the plan")
		run("helm", "upgrade", "operator", chart, "-n", managerNS, "--wait", "--reuse-values",
			"--set-string", "resources.requests.cpu=20m")
		run("kubectl", "wait", "--for=jsonpath={.status.current-tick}=3", profile, "--timeout=90s")
		Expect(uid(dgd)).To(Equal(dgdUID))

		By("uninstalling only Helm-managed objects")
		run("helm", "uninstall", "operator", "-n", managerNS, "--wait")
		run("kubectl", "get", "crd/inferenceprofiles.planner.tandemn.com")
		Expect(uid(plan)).To(Equal(planUID))
		Expect(uid(profile)).To(Equal(profileUID))
		Expect(uid(dgd)).To(Equal(dgdUID))
		Expect(run("kubectl", "get", profile, "-o", "jsonpath={.status.logical-counter}")).NotTo(BeEmpty())
		Expect(run("kubectl", "get", "inferenceprofile", "-n", workloadNS, "-o", "name")).To(BeEmpty())
	})
})
