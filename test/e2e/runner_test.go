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

// runnerSpecs runs a workflow on a real Forgejo. It needs the deployed manager.
func runnerSpecs() {
	kubectl := func(args ...string) string {
		out, err := utils.Run(exec.Command("kubectl", append([]string{"-n", runnersNamespace}, args...)...))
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
			{"get", "events", "--sort-by=.lastTimestamp"},
			{"logs", "forgejo", "--tail=50"},
		} {
			out, _ := utils.Run(exec.Command("kubectl", append([]string{"-n", runnersNamespace}, args...)...))
			_, _ = fmt.Fprintln(GinkgoWriter, out)
		}
	})

	It("should run jobs from Forgejo", func() {
		By("starting Forgejo")
		kubectl("apply", "-f", "test/e2e/testdata/forgejo.yaml")
		kubectl("wait", "--for=condition=Ready", "pod/forgejo", "--timeout=5m")

		forgejo := func(args ...string) string {
			return kubectl(append([]string{"exec", "forgejo", "--",
				"/app/gitea/gitea", "-c", "/data/app.ini", "-w", "/data", "admin", "user"}, args...)...)
		}
		forgejo("create", "--admin", "--username", "e2e", "--random-password", "--email", "e2e@example.com",
			"--must-change-password=false")
		token := strings.TrimSpace(forgejo("generate-access-token", "--username", "e2e", "--scopes", "all", "--raw"))
		api := func(method, path string, body any) string {
			data, err := json.Marshal(body)
			Expect(err).NotTo(HaveOccurred())
			return kubectl("exec", "forgejo", "--", "curl", "-sS", "--fail-with-body", "-X", method,
				"-H", "Authorization: token "+token, "-H", "Content-Type: application/json",
				"-d", string(data), "http://localhost:3000/api/v1"+path)
		}
		api("POST", "/orgs", map[string]any{"username": "acme"})
		api("POST", "/orgs/acme/repos", map[string]any{"name": "app", "private": true, "auto_init": true})

		By("creating the scale sets")
		kubectl("create", "secret", "generic", "forgejo-token", "--from-literal=token="+token)
		kubectl("apply", "-f", "test/e2e/testdata/scalesets.yaml")
		kubectl("wait", "--for=condition=Ready", "runnerscalesets", "--all", "--timeout=2m")

		By("pushing a workflow")
		workflow, err := os.ReadFile("test/e2e/testdata/workflow.yaml")
		Expect(err).NotTo(HaveOccurred())
		api("POST", "/repos/acme/app/contents/.forgejo/workflows/e2e.yaml", map[string]any{
			"message": "add a workflow", "content": base64.StdEncoding.EncodeToString(workflow),
		})

		By("waiting for its jobs")
		Eventually(func() string {
			var runs struct {
				Runs []struct{ Status string } `json:"workflow_runs"`
			}
			Expect(json.Unmarshal([]byte(api("GET", "/repos/acme/app/actions/runs", nil)), &runs)).To(Succeed())
			Expect(runs.Runs).To(HaveLen(1))
			Expect(runs.Runs[0].Status).NotTo(Equal("failure"))
			return runs.Runs[0].Status
		}, 8*time.Minute, 5*time.Second).Should(Equal("success"))
	})
}
