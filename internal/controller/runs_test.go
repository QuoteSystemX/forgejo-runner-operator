package controller

import (
	"context"
	"slices"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	actionsv1alpha1 "github.com/duchaineo1/forgejo-runner-operator/api/v1alpha1"
	"github.com/duchaineo1/forgejo-runner-operator/internal/forgejo"
)

var _ = Describe("Queue and priorities", func() {
	const webRun = "acme/web/actions/runs/7"
	var (
		ctx        context.Context
		fake       *fakeForgejo
		reconciler *RunnerScaleSetReconciler
		namespace  string
		now        time.Time
	)

	createSet := func(name, label string, priorities ...actionsv1alpha1.JobPriority) *actionsv1alpha1.RunnerScaleSet {
		rss := &actionsv1alpha1.RunnerScaleSet{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
			Spec: actionsv1alpha1.RunnerScaleSetSpec{
				RunnerTemplate: actionsv1alpha1.RunnerTemplate{
					Forgejo: actionsv1alpha1.ForgejoConfig{
						URL:            fake.URL,
						Scope:          actionsv1alpha1.ForgejoScope{Kind: actionsv1alpha1.ScopeInstance},
						TokenSecretRef: actionsv1alpha1.SecretKeyRef{Name: "forgejo-token"},
					},
					Labels: []string{label + ":docker://node:24"},
				},
				MaxRunners: 1,
				Priorities: priorities,
			},
		}
		Expect(k8sClient.Create(ctx, rss)).To(Succeed())
		return rss
	}

	job := func(id, run int64, status, label string, needs ...string) forgejo.Job {
		return forgejo.Job{
			ID: id, RunID: run, RepoID: 1, Handle: string(rune('a' + id)), Name: string(rune('a' + id)), Status: status,
			RunsOn: []string{label}, Needs: needs, HTMLURL: fake.URL + "/acme/web/actions/runs/1/jobs/0/attempt/1",
		}
	}

	poll := func(rss *actionsv1alpha1.RunnerScaleSet) actionsv1alpha1.RunnerScaleSetStatus {
		key := client.ObjectKeyFromObject(rss)
		_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
		Expect(err).NotTo(HaveOccurred())
		got := &actionsv1alpha1.RunnerScaleSet{}
		Expect(k8sClient.Get(ctx, key, got)).To(Succeed())
		return got.Status
	}

	queue := func(s actionsv1alpha1.RunnerScaleSetStatus) (out []string) {
		for _, q := range s.Queue {
			out = append(out, q.Name+" "+q.Reason)
		}
		return out
	}

	BeforeEach(func() {
		ctx = context.Background()
		fake = newFakeForgejo()
		DeferCleanup(fake.Close)
		now = time.Now()
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "queue-"}}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		namespace = ns.Name
		Expect(k8sClient.Create(ctx, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "forgejo-token", Namespace: namespace},
			StringData: map[string]string{"token": "test-token"},
		})).To(Succeed())
		reconciler = &RunnerScaleSetReconciler{
			Client: k8sClient, Scheme: k8sClient.Scheme(), Now: func() time.Time { return now },
		}
	})

	It("starts the job of the workflow with the higher priority first", func() {
		rss := createSet("linux", "docker", actionsv1alpha1.JobPriority{Priority: 5, Workflows: []string{"deploy.yml"}})
		fake.setJobs(job(1, 6, forgejo.JobStatusWaiting, "docker"), job(2, 7, forgejo.JobStatusWaiting, "docker"))
		fake.setRuns(false, map[int64]fakeRun{
			6: {Run: forgejo.Run{WorkflowID: "ci.yml"}}, 7: {Run: forgejo.Run{WorkflowID: "deploy.yml"}},
		})

		status := poll(rss)
		Expect(queue(status)).To(Equal([]string{"c RunnerStarting", "b MaxRunnersReached"}))
		Expect(status.Queue[0].Priority).To(BeEquivalentTo(5))
		Expect(status.Queue[0].Repository).To(Equal("acme/web"))
		Expect(meta.IsStatusConditionTrue(status.Conditions, ConditionRunDetails)).To(BeTrue())
		Expect(fake.readsOfRuns()).To(HaveLen(4))

		By("telling the runner the job's repository, and starting its counters at 0")
		var runners actionsv1alpha1.EphemeralRunnerList
		Expect(k8sClient.List(ctx, &runners, client.InNamespace(namespace))).To(Succeed())
		Expect(runners.Items).To(HaveLen(1))
		Expect(runners.Items[0].Spec.JobRepository).To(Equal("acme/web"))
		Expect(jobsCompleted.DeletePartialMatch(prometheus.Labels{"namespace": namespace})).To(Equal(len(jobResults)))

		By("reading each run once")
		poll(rss)
		now = now.Add(blockedRefresh)
		poll(rss)
		Expect(fake.readsOfRuns()).To(BeEmpty())
	})

	It("shows jobs that need one of another scale set", func() {
		small, big := createSet("small", "docker"), createSet("big", "big")
		fake.setJobs(job(1, 7, forgejo.JobStatusRunning, "docker"))
		blocked := job(2, 7, forgejo.JobStatusBlocked, "big", "build")
		fake.setRuns(false, map[int64]fakeRun{7: {jobs: []forgejo.Job{job(1, 7, forgejo.JobStatusRunning, "docker"), blocked}}})

		Expect(poll(small).Queue).To(BeEmpty())
		status := poll(big)
		Expect(queue(status)).To(Equal([]string{"c NeedsOtherJobs"}))
		Expect(status.Queue[0].Message).To(ContainSubstring("build"))
		Expect(status.WaitingJobs).To(BeZero())
		Expect(testutil.ToFloat64(scaleSetQueuedJobs.WithLabelValues(namespace, "big", reasonNeedsOtherJobs))).To(Equal(1.0))
		Expect(fake.readsOfRuns()).To(Equal([]string{webRun + "/jobs"}))

		By("reading again while a job is blocked, and not listing it twice once it waits")
		now = now.Add(blockedRefresh)
		poll(small)
		Expect(fake.readsOfRuns()).To(Equal([]string{webRun + "/jobs"}))
		fake.setJobs(job(2, 7, forgejo.JobStatusWaiting, "big", "build"))
		Expect(queue(poll(big))).To(Equal([]string{"c RunnerStarting"}))

		By("forgetting the run once it is over")
		fake.setJobs()
		poll(small)
		Expect(poll(big).Queue).To(BeEmpty())
		Expect(reconciler.runs.sources).To(BeEmpty())
		Expect(testutil.ToFloat64(scaleSetQueuedJobs.WithLabelValues(namespace, "big", reasonNeedsOtherJobs))).To(Equal(0.0))
	})

	It("works with a token that may not read repositories, and says what is missing", func() {
		rss := createSet("linux", "docker",
			actionsv1alpha1.JobPriority{Priority: 9, Events: []string{"push"}},
			actionsv1alpha1.JobPriority{Priority: 5, Jobs: []string{"c"}})
		fake.setJobs(job(1, 7, forgejo.JobStatusWaiting, "docker"), job(2, 7, forgejo.JobStatusWaiting, "docker"))
		fake.setRuns(true, nil)

		status := poll(rss)
		Expect(queue(status)).To(Equal([]string{"c RunnerStarting", "b MaxRunnersReached"}))
		condition := meta.FindStatusCondition(status.Conditions, ConditionRunDetails)
		Expect(condition.Status).To(Equal(metav1.ConditionFalse))
		Expect(condition.Reason).To(Equal("Forbidden"))
		Expect(meta.IsStatusConditionTrue(status.Conditions, ConditionReady)).To(BeTrue())

		By("asking only once a minute")
		poll(rss)
		Expect(fake.readsOfRuns()).To(HaveLen(1))
		now = now.Add(runReadPause)
		fake.setRuns(false, map[int64]fakeRun{7: {Run: forgejo.Run{Event: "push"}}})
		status = poll(rss)
		Expect(meta.IsStatusConditionTrue(status.Conditions, ConditionRunDetails)).To(BeTrue())
		Expect(status.Queue[0].Priority).To(BeEquivalentTo(9))
	})

	It("goes on with the other runs when one can't be read", func() {
		rss := createSet("linux", "docker", actionsv1alpha1.JobPriority{Priority: 9, Events: []string{"push"}})
		other := job(2, 8, forgejo.JobStatusWaiting, "docker")
		fake.setJobs(job(1, 7, forgejo.JobStatusWaiting, "docker"), other)
		fake.setRuns(false, map[int64]fakeRun{8: {Run: forgejo.Run{Event: "push"}}})
		poll(rss)
		Expect(fake.readsOfRuns()).To(HaveLen(1), "none has worked yet: it may be the token")
		now = now.Add(runReadPause)
		// Run 7 fails again, and has to wait again, but 8 doesn't.
		status := poll(rss)
		Expect(status.Queue).To(ContainElement(And(HaveField("Name", "c"), HaveField("Priority", BeEquivalentTo(9)))))
		condition := meta.FindStatusCondition(status.Conditions, ConditionRunDetails)
		Expect(condition.Reason).To(Equal("NotFound"))
		Expect(condition.Message).To(ContainSubstring("acme/web"))
		Expect(fake.readsOfRuns()).To(Equal([]string{"acme/web/actions/runs/8", webRun, "acme/web/actions/runs/8/jobs"}))
		poll(rss)
		Expect(fake.readsOfRuns()).To(BeEmpty())
	})

	It("reads a few runs per poll, the ones it knows nothing of first", func() {
		rss := createSet("linux", "docker")
		var jobs []forgejo.Job
		runs := map[int64]fakeRun{}
		for run := range int64(runsPerPoll + 2) {
			jobs = append(jobs, job(run+1, run+1, forgejo.JobStatusRunning, "docker"))
			runs[run+1] = fakeRun{jobs: []forgejo.Job{job(90-run, run+1, forgejo.JobStatusBlocked, "docker")}}
		}
		fake.setJobs(jobs...)
		fake.setRuns(false, runs)
		poll(rss)
		Expect(fake.readsOfRuns()).To(HaveLen(runsPerPoll))
		now = now.Add(blockedRefresh)
		status := poll(rss)
		Expect(fake.readsOfRuns()[:3]).To(Equal([]string{
			"acme/web/actions/runs/11/jobs", "acme/web/actions/runs/12/jobs", "acme/web/actions/runs/1/jobs",
		}))
		Expect(status.Queue).To(HaveLen(runsPerPoll + 2))
		Expect(status.Queue[0].Name).To(Equal(string(rune('a'+90-runsPerPoll-1))), "the oldest job comes first")
	})

	It("gives a low priority only one turn, and forgets everything about a deleted set", func() {
		rss := createSet("linux", "docker", actionsv1alpha1.JobPriority{Priority: 1, Jobs: []string{"c", "d"}})
		jobs := []forgejo.Job{
			job(1, 7, forgejo.JobStatusWaiting, "docker"), job(2, 7, forgejo.JobStatusWaiting, "docker"),
			job(3, 7, forgejo.JobStatusWaiting, "docker"),
		}
		low2 := job(4, 7, forgejo.JobStatusWaiting, "docker")
		fake.setJobs(append(jobs, low2)...)
		key := client.ObjectKeyFromObject(rss)
		reconciler.jobs.update(key, append(jobs, low2), now.Add(-lowPriorityTurn))
		Expect(poll(rss).Queue[0].Name).To(Equal("b"))

		fake.setJobs(jobs[1], jobs[2], low2)
		Expect(k8sClient.DeleteAllOf(ctx, &actionsv1alpha1.EphemeralRunner{}, client.InNamespace(namespace))).To(Succeed())
		Expect(poll(rss).Queue[0].Name).To(Equal("c"), "e is low as well, but b had the turn")

		Expect(k8sClient.Delete(ctx, rss)).To(Succeed())
		_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
		Expect(err).NotTo(HaveOccurred())
		Expect(reconciler.runs.sources).To(BeEmpty())
		Expect(reconciler.jobs.turns).To(BeEmpty())
	})

	It("keeps what different tokens see apart, and leaves a source the set moved away from", func() {
		rss := createSet("linux", "docker")
		fake.setJobs(job(1, 7, forgejo.JobStatusRunning, "docker"))
		fake.setRuns(false, map[int64]fakeRun{7: {}})
		poll(rss)
		elsewhere := rss.DeepCopy()
		elsewhere.Namespace = "other"
		Expect(runSourceKey(elsewhere)).NotTo(Equal(runSourceKey(rss)))

		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(rss), rss)).To(Succeed())
		Expect(k8sClient.Create(ctx, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "second", Namespace: namespace},
			StringData: map[string]string{"token": "test-token"},
		})).To(Succeed())
		rss.Spec.Forgejo.TokenSecretRef.Name = "second"
		Expect(k8sClient.Update(ctx, rss)).To(Succeed())
		poll(rss)
		Expect(reconciler.runs.sources).To(HaveLen(1))
		Expect(reconciler.runs.sources).To(HaveKey(runSourceKey(rss)))
	})
})

func TestRunTrackerDoesNotBlameRunsForTheTimeOthersTook(t *testing.T) {
	var tracker runTracker
	jobs := []forgejo.Job{waitingJob(1, "a"), waitingJob(2, "b")}
	for i := range jobs {
		jobs[i].RunID, jobs[i].HTMLURL = int64(7+i), "http://forgejo/acme/web/actions/runs/1/jobs/0/attempt/1"
	}
	tracker.see(types.NamespacedName{Name: "linux"}, "source", forgejo.Scope{}, jobs)
	read := func(now time.Time, takesTooLong int64) (asked []int64) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		tracker.read(ctx, "source", now, func(*runInfo) bool { return true },
			func(ctx context.Context, _ string, id int64) (func(*runInfo), error) {
				if _, ok := ctx.Deadline(); !ok {
					t.Error("nothing limits how long the scaling waits")
				}
				asked = append(asked, id)
				if id == takesTooLong {
					cancel()
				}
				return func(info *runInfo) { info.blocked, info.blockedRead = jobs, now }, ctx.Err()
			})
		return asked
	}
	infos := func() (seven, eight *runInfo) {
		for key, info := range tracker.sources["source"].runs {
			if key.run == 7 {
				seven = info
			} else {
				eight = info
			}
		}
		return seven, eight
	}
	if asked := read(planNow, 8); !slices.Equal(asked, []int64{7, 8}) {
		t.Fatalf("asked %v", asked)
	}
	if _, eight := infos(); eight.problem != nil {
		t.Errorf("8 is blamed: %v", eight.problem)
	}
	// 8 comes first now, and has nobody else to blame. Nor is 7 asked in vain.
	if asked := read(planNow.Add(time.Second), 0); !slices.Equal(asked, []int64{8, 7}) {
		t.Fatalf("asked %v", asked)
	}
	if asked := read(planNow.Add(2*time.Second), 7); !slices.Equal(asked, []int64{7}) {
		t.Fatalf("asked %v", asked)
	}
	if seven, _ := infos(); seven.problem == nil || seven.blocked != nil {
		t.Errorf("7 = %+v, want a problem and no outdated jobs", seven)
	}
}
