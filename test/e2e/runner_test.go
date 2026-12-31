//go:build e2e
// +build e2e

package e2e

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/duchaineo1/forgejo-runner-operator/test/utils"
)

const runnersNamespace = "e2e-runners"

// leaderElectionID is LeaderElectionID in cmd/main.go.
const leaderElectionID = "10636bfe.quotesystemx.github.io"

// runnerSpecs runs a workflow on a real Forgejo. It needs the deployed manager.
func runnerSpecs() {
	tryKubectl := func(args ...string) (string, error) {
		return utils.Run(exec.Command("kubectl", append([]string{"-n", runnersNamespace}, args...)...))
	}
	kubectl := func(args ...string) string {
		out, err := tryKubectl(args...)
		ExpectWithOffset(1, err).NotTo(HaveOccurred())
		return out
	}

	AfterAll(func() {
		// Before the manager goes: the runners have a finalizer.
		kubectl("delete", "runnerscalesets", "--all", "--ignore-not-found", "--timeout=2m")
		kubectl("delete", "ns", runnersNamespace, "--ignore-not-found")
	})

	AfterEach(func() {
		if !CurrentSpecReport().Failed() {
			return
		}
		for _, args := range [][]string{
			{"get", "runnerscalesets,ephemeralrunners,pods,pvc", "-o", "wide"},
			{"describe", "pods"},
			{"get", "events", "--sort-by=.lastTimestamp"},
			{"logs", "forgejo", "--tail=50"},
		} {
			out, _ := tryKubectl(args...)
			_, _ = fmt.Fprintln(GinkgoWriter, out)
		}
	})

	It("should run jobs from Forgejo", func() {
		By("starting Forgejo and S3")
		kubectl("apply", "-f", "test/e2e/testdata/forgejo.yaml")
		kubectl("create", "secret", "tls", "s3-tls", "--cert="+s3CertDir+"/tls.crt", "--key="+s3CertDir+"/tls.key")
		kubectl("apply", "-f", "test/e2e/testdata/s3.yaml")
		kubectl("wait", "--for=condition=Ready", "pod/forgejo", "--timeout=5m")

		forgejo := func(args ...string) string {
			return kubectl(append([]string{"exec", "forgejo", "--",
				"/app/gitea/gitea", "-c", "/data/app.ini", "-w", "/data", "admin", "user"}, args...)...)
		}
		forgejo("create", "--admin", "--username", "e2e", "--random-password", "--email", "e2e@example.com",
			"--must-change-password=false")
		token := strings.TrimSpace(forgejo("generate-access-token", "--username", "e2e", "--scopes", "all", "--raw"))
		curl := []string{"exec", "forgejo", "--", "curl", "-sS", "--fail-with-body",
			"-H", "Authorization: token " + token, "-H", "Content-Type: application/json"}
		post := func(path string, body any) {
			data, err := json.Marshal(body)
			Expect(err).NotTo(HaveOccurred())
			kubectl(append(curl, "-d", string(data), "http://localhost:3000/api/v1"+path)...)
		}
		post("/orgs", map[string]any{"username": "acme"})
		post("/orgs/acme/repos", map[string]any{"name": "app", "private": true, "auto_init": true})

		By("closing the network of the runners")
		policy, err := os.ReadFile("examples/network-policy.yaml")
		Expect(err).NotTo(HaveOccurred())
		apply := exec.Command("kubectl", "apply", "-f", "-")
		apply.Stdin = strings.NewReader(strings.NewReplacer(
			"namespace: forgejo-runners", "namespace: "+runnersNamespace,
			"metadata.name: forgejo\n", "metadata.name: "+runnersNamespace+"\n",
			"metadata.name: forgejo-runner-operator\n", "metadata.name: "+namespace+"\n",
		).Replace(string(policy)))
		_, err = utils.Run(apply)
		Expect(err).NotTo(HaveOccurred())

		By("creating the scale sets")
		kubectl("create", "secret", "generic", "forgejo-token", "--from-literal=token="+token)
		kubectl("apply", "-f", "test/e2e/testdata/scalesets.yaml")
		kubectl("wait", "--for=condition=Ready", "runnerscalesets", "--all", "--timeout=2m")

		By("adding a second replica of the manager")
		manager := func(args ...string) string {
			out, err := utils.Run(exec.Command("kubectl", append([]string{"-n", namespace}, args...)...))
			ExpectWithOffset(1, err).NotTo(HaveOccurred())
			return out
		}
		manager("scale", "deployment", "-l", "control-plane=controller-manager", "--replicas=2")
		manager("rollout", "status", "deployment", "-l", "control-plane=controller-manager", "--timeout=2m")
		leader := func() string {
			holder := manager("get", "lease", leaderElectionID, "-o", "jsonpath={.spec.holderIdentity}")
			pod, _, _ := strings.Cut(holder, "_")
			return pod
		}
		stopped := leader()
		manager("rollout", "status", "deployment", "forgejo-runner-operator-cache", "--timeout=5m")

		By("pushing a workflow")
		workflow, err := os.ReadFile("test/e2e/testdata/workflow.yaml")
		Expect(err).NotTo(HaveOccurred())
		post("/repos/acme/app/contents/.forgejo/workflows/e2e.yaml", map[string]any{
			"message": "add a workflow", "content": base64.StdEncoding.EncodeToString(workflow),
		})

		By("stopping the active replica while a job runs")
		Eventually(func() string {
			return kubectl("get", "ephemeralrunners", "-o", "jsonpath={.items[?(@.spec.scaleSetName=='host')].status.phase}")
		}, 3*time.Minute, time.Second).Should(ContainSubstring("Running"))
		manager("delete", "pod", stopped, "--wait=false")
		// Less than the 15 seconds after which the lease would run out by itself.
		Eventually(leader, 10*time.Second).ShouldNot(Or(BeEmpty(), Equal(stopped)))

		By("waiting for its jobs")
		Eventually(func(g Gomega) {
			out, err := tryKubectl(append(curl, "http://localhost:3000/api/v1/repos/acme/app/actions/runs")...)
			g.Expect(err).NotTo(HaveOccurred())
			var runs struct {
				Runs []struct{ Status string } `json:"workflow_runs"`
			}
			g.Expect(json.Unmarshal([]byte(out), &runs)).To(Succeed())
			g.Expect(runs.Runs).To(HaveLen(1))
			if runs.Runs[0].Status == "failure" {
				StopTrying("a job failed").Now()
			}
			g.Expect(runs.Runs[0].Status).To(Equal("success"))
		}, 8*time.Minute, 5*time.Second).Should(Succeed())
	})
}
