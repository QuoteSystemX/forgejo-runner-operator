package controller

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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

	It("does not ask again about a run it can't see", func() {
		rss := createSet("linux", "docker", actionsv1alpha1.JobPriority{Priority: 9, Events: []string{"push"}})
		fake.setJobs(job(1, 7, forgejo.JobStatusWaiting, "docker"))
		poll(rss)
		now = now.Add(time.Hour)
		poll(rss)
		Expect(fake.readsOfRuns()).To(Equal([]string{webRun}))
	})
})
