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
	"errors"
	"fmt"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	actionsv1alpha1 "github.com/duchaineo1/forgejo-runner-operator/api/v1alpha1"
	"github.com/duchaineo1/forgejo-runner-operator/internal/cacheserver"
	"github.com/duchaineo1/forgejo-runner-operator/internal/forgejo"
)

var ephemeralRunnerResource = actionsv1alpha1.GroupVersion.WithResource("ephemeralrunners").GroupResource()

var _ = Describe("EphemeralRunner controller", func() {
	var (
		ctx        context.Context
		fake       *fakeForgejo
		reconciler *EphemeralRunnerReconciler
		namespace  string
	)

	newRunner := func(name, handle string) *actionsv1alpha1.EphemeralRunner {
		return &actionsv1alpha1.EphemeralRunner{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
			Spec: actionsv1alpha1.EphemeralRunnerSpec{
				RunnerTemplate: actionsv1alpha1.RunnerTemplate{
					Forgejo: actionsv1alpha1.ForgejoConfig{
						URL:            fake.URL,
						Scope:          actionsv1alpha1.ForgejoScope{Kind: actionsv1alpha1.ScopeInstance},
						TokenSecretRef: actionsv1alpha1.SecretKeyRef{Name: "forgejo-token"},
					},
					Labels: []string{"docker:docker://node:24"},
				},
				ScaleSetName: "linux",
				JobHandle:    handle,
				JobID:        42,
				TemplateHash: "abc",
			},
		}
	}

	reconcileRunner := func(er *actionsv1alpha1.EphemeralRunner) (reconcile.Result, error) {
		return reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(er)})
	}

	get := func(er *actionsv1alpha1.EphemeralRunner) *actionsv1alpha1.EphemeralRunner {
		out := &actionsv1alpha1.EphemeralRunner{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(er), out)).To(Succeed())
		return out
	}

	// setPodPhase stands in for the kubelet, which envtest does not run.
	setPodPhase := func(er *actionsv1alpha1.EphemeralRunner, phase corev1.PodPhase, exitCode int32) {
		pod := &corev1.Pod{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(er), pod)).To(Succeed())
		pod.Status.Phase = phase
		if phase == corev1.PodSucceeded || phase == corev1.PodFailed {
			pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
				Name:  RunnerContainerName,
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: exitCode, Reason: "Completed"}},
			}}
		}
		Expect(k8sClient.Status().Update(ctx, pod)).To(Succeed())
	}

	BeforeEach(func() {
		ctx = context.Background()
		fake = newFakeForgejo()
		DeferCleanup(fake.Close)

		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "er-"}}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		namespace = ns.Name
		Expect(k8sClient.Create(ctx, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "forgejo-token", Namespace: namespace},
			StringData: map[string]string{"token": "test-token"},
		})).To(Succeed())

		reconciler = &EphemeralRunnerReconciler{
			Client: k8sClient, APIReader: k8sClient, Scheme: k8sClient.Scheme(),
			CacheKeySecret: client.ObjectKey{Namespace: namespace, Name: "cache-key"},
		}
	})

	It("registers an ephemeral runner, stores its credentials and starts a pod bound to the job", func() {
		er := newRunner("linux-abcde", "handle-1")
		Expect(k8sClient.Create(ctx, er)).To(Succeed())

		_, err := reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())

		got := get(er)
		Expect(got.Finalizers).To(ContainElement(RunnerFinalizer))
		Expect(got.Status.Phase).To(Equal(actionsv1alpha1.EphemeralRunnerRegistered))
		Expect(got.Status.RunnerID).To(BeEquivalentTo(1))
		Expect(got.Status.RunnerUUID).To(Equal("uuid-1"))
		Expect(got.Status.PodName).To(Equal(er.Name))

		rn, ok := fake.runner(1)
		Expect(ok).To(BeTrue())
		Expect(rn.Ephemeral).To(BeTrue())
		Expect(rn.Name).To(Equal(er.Name))
		Expect(rn.Description).To(Equal(ManagedByPrefix + namespace + "/linux"))

		secret := &corev1.Secret{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(er), secret)).To(Succeed())
		Expect(string(secret.Data[SecretKeyToken])).To(Equal("token-1"))
		Expect(secret.OwnerReferences).To(HaveLen(1))

		pod := &corev1.Pod{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(er), pod)).To(Succeed())
		Expect(pod.OwnerReferences).To(HaveLen(1))
		runner := findRunnerContainer(pod.Spec.Containers)
		Expect(runner).NotTo(BeNil())
		cmd := strings.Join(runner.Command, " ")
		Expect(cmd).To(ContainSubstring("one-job --url " + fake.URL + " --uuid uuid-1"))
		Expect(cmd).To(ContainSubstring("--handle handle-1 --wait"))
		Expect(cmd).NotTo(ContainSubstring("token-1"), "the token must not be in the pod spec")
	})

	It("gives a runner the cache settings and its namespace's secret", func() {
		er := newRunner("linux-cached", "handle-1")
		er.Spec.Cache = testCacheRef
		Expect(k8sClient.Create(ctx, er)).To(Succeed())

		_, err := reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())

		key := &corev1.Secret{}
		Expect(k8sClient.Get(ctx, reconciler.CacheKeySecret, key)).To(Succeed(), "the key is created when missing")
		Expect(key.Data[CacheKeySecretKey]).To(HaveLen(64))
		want := cacheserver.TenantSecret(key.Data[CacheKeySecretKey], cacheserver.TenantOf(namespace, er.Spec.Forgejo.URL))

		secret := &corev1.Secret{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(er), secret)).To(Succeed())
		Expect(string(secret.Data[SecretKeyCacheSecret])).To(Equal(want))
		config := string(secret.Data[SecretKeyConfig])
		Expect(config).To(ContainSubstring("external_server: " + testCacheRef.URL + "?tenant=" + namespace + "-"))
		Expect(config).NotTo(ContainSubstring(want), "the secret is read from a file, not written in the config")

		again, err := EnsureCacheKey(ctx, k8sClient, reconciler.CacheKeySecret)
		Expect(err).NotTo(HaveOccurred())
		Expect(again).To(Equal(key.Data[CacheKeySecretKey]), "the key stays")
	})

	It("fails without registering when the config isn't YAML", func() {
		er := newRunner("linux-badcfg", "")
		er.Spec.Config = "runner: [unclosed"
		Expect(k8sClient.Create(ctx, er)).To(Succeed())

		_, err := reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred(), "a permanent failure is recorded, not retried")
		got := get(er)
		Expect(got.Status.Phase).To(Equal(actionsv1alpha1.EphemeralRunnerFailed))
		Expect(got.Status.Reason).To(Equal("InvalidConfig"))
		_, registered := fake.runner(1)
		Expect(registered).To(BeFalse())
	})

	It("does not register a runner without a usable cache key", func() {
		Expect(k8sClient.Create(ctx, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: reconciler.CacheKeySecret.Name, Namespace: namespace},
		})).To(Succeed())
		er := newRunner("linux-nokey", "")
		er.Spec.Cache = testCacheRef
		Expect(k8sClient.Create(ctx, er)).To(Succeed())

		_, err := reconcileRunner(er)
		Expect(err).To(MatchError(ContainSubstring("has no key")))
		Expect(get(er).Status.Phase).To(Equal(actionsv1alpha1.EphemeralRunnerPending))
		_, registered := fake.runner(1)
		Expect(registered).To(BeFalse())
	})

	It("does not register twice when the status write was lost", func() {
		er := newRunner("linux-lost1", "")
		Expect(k8sClient.Create(ctx, er)).To(Succeed())
		_, err := reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())

		// Forget the registration in status, as if the update had failed.
		got := get(er)
		got.Status = actionsv1alpha1.EphemeralRunnerStatus{}
		Expect(k8sClient.Status().Update(ctx, got)).To(Succeed())

		_, err = reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())
		Expect(fake.registered()).To(Equal(1))
		Expect(get(er).Status.RunnerID).To(BeEquivalentTo(1))
	})

	It("tracks the job through Running to Succeeded", func() {
		er := newRunner("linux-run01", "handle-2")
		Expect(k8sClient.Create(ctx, er)).To(Succeed())
		_, err := reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())

		setPodPhase(er, corev1.PodRunning, 0)
		fake.setRunnerStatus(1, "active")
		res, err := reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(BeNumerically(">", 0))
		Expect(get(er).Status.Phase).To(Equal(actionsv1alpha1.EphemeralRunnerRunning))

		setPodPhase(er, corev1.PodSucceeded, 0)
		_, err = reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())
		Expect(get(er).Status.Phase).To(Equal(actionsv1alpha1.EphemeralRunnerSucceeded))
	})

	It("records since when a runner has been online without its job", func() {
		er := newRunner("linux-wait1", "handle-w")
		Expect(k8sClient.Create(ctx, er)).To(Succeed())
		for range 2 {
			_, err := reconcileRunner(er)
			Expect(err).NotTo(HaveOccurred())
		}
		Expect(meta.FindStatusCondition(get(er).Status.Conditions, ConditionWaitingForJob)).To(BeNil(), "still offline")

		fake.setRunnerStatus(1, "idle")
		_, err := reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())
		Expect(heldBack(get(er), time.Now().Add(heldAfter))).To(BeTrue())
	})

	It("tells an idle runner's pod which job it got", func() {
		er := newRunner("linux-idle-9", "")
		Expect(k8sClient.Create(ctx, er)).To(Succeed())
		_, err := reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())
		pod := &corev1.Pod{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(er), pod)).To(Succeed())
		pod.Status.Phase = corev1.PodRunning
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name: RunnerContainerName, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		}}
		Expect(k8sClient.Status().Update(ctx, pod)).To(Succeed())
		_, err = reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())
		Expect(ready(get(er))).To(BeTrue())

		er = get(er)
		er.Spec.JobHandle = "handle-9"
		Expect(k8sClient.Update(ctx, er)).To(Succeed())
		_, err = reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(er), pod)).To(Succeed())
		Expect(pod.Annotations).To(HaveKeyWithValue(AnnotationJobHandle, "handle-9"))
		Expect(meta.FindStatusCondition(get(er).Status.Conditions, ConditionWaitingForJob)).To(BeNil(), "counts anew")
	})

	It("marks the runner Failed when the runner exits non-zero", func() {
		er := newRunner("linux-fail1", "handle-3")
		Expect(k8sClient.Create(ctx, er)).To(Succeed())
		_, err := reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())

		setPodPhase(er, corev1.PodFailed, 3)
		_, err = reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())
		got := get(er)
		Expect(got.Status.Phase).To(Equal(actionsv1alpha1.EphemeralRunnerFailed))
		Expect(got.Status.Message).To(ContainSubstring("code 3"))
	})

	DescribeTable("doesn't report a write that lost a race as an error",
		func(lost func(name string) error, wantRetry bool) {
			er := newRunner("linux-race1", "handle-race")
			Expect(k8sClient.Create(ctx, er)).To(Succeed())
			watcher, err := client.NewWithWatch(cfg, client.Options{Scheme: k8sClient.Scheme()})
			Expect(err).NotTo(HaveOccurred())
			reconciler.Client = interceptor.NewClient(watcher, interceptor.Funcs{
				Update: func(context.Context, client.WithWatch, client.Object, ...client.UpdateOption) error {
					return lost(er.Name)
				},
			})
			result, err := reconcileRunner(er)
			Expect(err).NotTo(HaveOccurred())
			Expect(!result.IsZero()).To(Equal(wantRetry))
		},
		Entry("the cache was behind", func(name string) error {
			return apierrors.NewConflict(ephemeralRunnerResource, name, errors.New("modified"))
		}, true),
		Entry("the runner is deleted", func(name string) error {
			return apierrors.NewNotFound(ephemeralRunnerResource, name)
		}, false),
	)

	It("still reports the same answers about another object", func() {
		secret := apierrors.NewNotFound(corev1.Resource("secrets"), "forgejo-token")
		Expect(aboutRunner(fmt.Errorf("token: %w", secret))).To(BeFalse())
		quota := apierrors.NewConflict(corev1.Resource("resourcequotas"), "quota", errors.New("modified"))
		Expect(aboutRunner(quota)).To(BeFalse())
	})

	It("marks the runner Failed when its pod disappears", func() {
		er := newRunner("linux-gone1", "handle-4")
		Expect(k8sClient.Create(ctx, er)).To(Succeed())
		_, err := reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Delete(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: er.Name, Namespace: namespace}})).To(Succeed())
		_, err = reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())
		Expect(get(er).Status.Reason).To(Equal("PodDeleted"))
	})

	It("counts how the runner's job ended and how long it ran", func() {
		er := newRunner("linux-result", "handle-r")
		er.Spec.JobRepository = "acme/web"
		Expect(k8sClient.Create(ctx, er)).To(Succeed())
		_, err := reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())
		setPodPhase(er, corev1.PodRunning, 0)
		fake.setRunnerStatus(1, "active")
		_, err = reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())

		started := time.Now().Add(-time.Minute)
		stopped := started.Add(30 * time.Second)
		fake.setOneJob(forgejo.Job{
			ID: 42, Handle: "handle-r", Status: forgejo.JobStatusFailure,
			Steps: []forgejo.JobStep{{Started: &started, Stopped: &stopped}},
		})
		setPodPhase(er, corev1.PodSucceeded, 0)
		_, err = reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())
		_, err = reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())

		Expect(testutil.ToFloat64(jobsCompleted.WithLabelValues(namespace, "linux", "acme/web", "failure"))).To(BeEquivalentTo(1))
		Expect(fake.readsOfRuns()).To(HaveLen(1))
		var m dto.Metric
		Expect(jobDuration.WithLabelValues(namespace, "linux", "acme/web").(prometheus.Metric).Write(&m)).To(Succeed())
		Expect(m.GetHistogram().GetSampleSum()).To(BeNumerically("~", 30, 0.01))
	})

	It("doesn't take the result of another attempt for the runner's", func() {
		er := newRunner("linux-attempt", "handle-a1")
		er.Spec.JobRepository = "acme/web"
		Expect(k8sClient.Create(ctx, er)).To(Succeed())
		_, err := reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())
		fake.setOneJob(forgejo.Job{ID: 42, Handle: "handle-a2", Status: forgejo.JobStatusSuccess})
		unknown := jobsCompleted.WithLabelValues(namespace, "linux", "acme/web", jobResultUnknown)
		before := testutil.ToFloat64(unknown)
		setPodPhase(er, corev1.PodSucceeded, 0)
		_, err = reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())
		Expect(testutil.ToFloat64(unknown)).To(Equal(before + 1))
	})

	// lose takes the pod of a runner with a job away and returns the runner.
	lose := func(name string, job forgejo.Job) *actionsv1alpha1.EphemeralRunner {
		er := newRunner(name, "handle-l")
		er.Spec.JobRepository = "acme/web"
		er.Spec.RerunLostJobs = 1
		Expect(k8sClient.Create(ctx, er)).To(Succeed())
		_, err := reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())
		setPodPhase(er, corev1.PodRunning, 0)
		fake.setRunnerStatus(1, "active")
		_, err = reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())
		job.ID, job.TaskID = 42, 7
		if job.Handle == "" {
			job.Handle = "handle-l"
		}
		fake.setOneJob(job)
		Expect(k8sClient.Delete(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: er.Name, Namespace: namespace}},
			client.GracePeriodSeconds(0))).To(Succeed())
		_, err = reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())
		Expect(get(er).Status.Phase).To(Equal(actionsv1alpha1.EphemeralRunnerFailed))
		Expect(rerunPending(get(er))).To(BeTrue())
		return er
	}

	It("ends the job of a lost runner and starts it again", func() {
		er := lose("linux-lost", forgejo.Job{Status: forgejo.JobStatusRunning, Attempt: 1})
		result, err := reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())
		Expect(result.RequeueAfter).To(Equal(conflictRetryDelay))
		Expect(fake.oneJob.Status).To(Equal(forgejo.JobStatusFailure))
		Expect(fake.reruns).To(BeZero())

		for range 2 { // the second time there is nothing left to do
			_, err = reconcileRunner(er)
			Expect(err).NotTo(HaveOccurred())
		}
		Expect(fake.reruns).To(Equal(1))
		Expect(meta.IsStatusConditionTrue(get(er).Status.Conditions, ConditionJobRerun)).To(BeTrue())
	})

	DescribeTable("leaves the job of a lost runner alone", func(name, reason string, rerunsFail int, job forgejo.Job) {
		fake.rerunsFail = rerunsFail
		er := lose(name, job)
		_, err := reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())
		Expect(fake.reruns).To(BeZero())
		c := meta.FindStatusCondition(get(er).Status.Conditions, ConditionJobRerun)
		Expect(c.Status).To(Equal(metav1.ConditionFalse))
		Expect(c.Reason).To(Equal(reason))
	},
		Entry("after the last attempt", "lost-limit", "LimitReached", 0, forgejo.Job{Status: forgejo.JobStatusFailure, Attempt: 2}),
		Entry("when it was cancelled", "lost-cancel", "NotNeeded", 0, forgejo.Job{Status: forgejo.JobStatusCancelled, Attempt: 1}),
		Entry("when somebody started it again", "lost-again", "NewAttempt", 0, forgejo.Job{Handle: "other", Attempt: 2}),
		Entry("without the permission", "lost-403", "Forbidden", 403, forgejo.Job{Status: forgejo.JobStatusFailure, Attempt: 1}),
		Entry("when the run is gone", "lost-404", "NotFound", 404, forgejo.Job{Status: forgejo.JobStatusFailure, Attempt: 1}),
		Entry("but tries again after an error", "lost-500", reasonRerunPending, 500,
			forgejo.Job{Status: forgejo.JobStatusFailure, Attempt: 1}),
	)

	It("gives up on a job that can't be started again", func() {
		fake.rerunsFail = 500
		er := get(lose("lost-long", forgejo.Job{Status: forgejo.JobStatusFailure, Attempt: 1}))
		meta.FindStatusCondition(er.Status.Conditions, ConditionJobRerun).LastTransitionTime =
			metav1.NewTime(time.Now().Add(-rerunTimeout - time.Minute))
		Expect(k8sClient.Status().Update(ctx, er)).To(Succeed())
		_, err := reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())
		Expect(meta.FindStatusCondition(get(er).Status.Conditions, ConditionJobRerun).Reason).To(Equal("GaveUp"))
	})

	It("doesn't start a job again that its runner never had", func() {
		er := newRunner("linux-early", "handle-e")
		er.Spec.JobRepository = "acme/web"
		er.Spec.RerunLostJobs = 1
		Expect(k8sClient.Create(ctx, er)).To(Succeed())
		_, err := reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())
		setPodPhase(er, corev1.PodFailed, 1)
		_, err = reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())
		Expect(get(er).Status.Phase).To(Equal(actionsv1alpha1.EphemeralRunnerFailed))
		Expect(meta.FindStatusCondition(get(er).Status.Conditions, ConditionJobRerun)).To(BeNil())
	})

	It("starts the job again when Forgejo removed the runner while its pod was taken away", func() {
		er := newRunner("linux-drain", "handle-d")
		er.Spec.JobRepository = "acme/web"
		er.Spec.RerunLostJobs = 1
		Expect(k8sClient.Create(ctx, er)).To(Succeed())
		_, err := reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())
		setPodPhase(er, corev1.PodRunning, 0)
		fake.setRunnerStatus(1, "active")
		_, err = reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())

		pod := &corev1.Pod{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(er), pod)).To(Succeed())
		pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
			Type: corev1.DisruptionTarget, Status: corev1.ConditionTrue, Reason: "EvictionByEvictionAPI",
		})
		Expect(k8sClient.Status().Update(ctx, pod)).To(Succeed())
		fake.setOneJob(forgejo.Job{ID: 42, Handle: "handle-d", Status: forgejo.JobStatusFailure, Attempt: 1})
		fake.removeRunner(1)
		for range 2 {
			_, err = reconcileRunner(er)
			Expect(err).NotTo(HaveOccurred())
		}
		Expect(get(er).Status.Reason).To(Equal("RunnerGone"))
		Expect(fake.reruns).To(Equal(1))
	})

	It("keeps a runner whose pod the cache doesn't have yet", func() {
		er := newRunner("linux-stale1", "handle-15")
		Expect(k8sClient.Create(ctx, er)).To(Succeed())
		_, err := reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())

		reconciler.Client = podlessClient{k8sClient}
		_, err = reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())
		Expect(get(er).Status.Phase).To(Equal(actionsv1alpha1.EphemeralRunnerRegistered))
	})

	It("finishes the runner when Forgejo removed it while its pod still runs", func() {
		er := newRunner("linux-cancel1", "handle-10")
		Expect(k8sClient.Create(ctx, er)).To(Succeed())
		_, err := reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())

		setPodPhase(er, corev1.PodRunning, 0)
		fake.removeRunner(1)
		_, err = reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())
		got := get(er)
		Expect(got.Status.Phase).To(Equal(actionsv1alpha1.EphemeralRunnerSucceeded))
		Expect(got.Status.Reason).To(Equal("RunnerGone"))
		pod := &corev1.Pod{}
		err = k8sClient.Get(ctx, client.ObjectKeyFromObject(er), pod)
		Expect(apierrors.IsNotFound(err) || err == nil && !pod.DeletionTimestamp.IsZero()).To(BeTrue(), "the pod is being deleted")
	})

	It("leaves the pod of a removed runner the grace period the user has set", func() {
		er := newRunner("linux-cancel2", "handle-10b")
		er.Spec.Template.Spec.TerminationGracePeriodSeconds = new(int64(60))
		Expect(k8sClient.Create(ctx, er)).To(Succeed())
		_, err := reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())

		setPodPhase(er, corev1.PodRunning, 0)
		fake.removeRunner(1)
		_, err = reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())
		Expect(get(er).Status.Reason).To(Equal("RunnerGone"))
		pod := &corev1.Pod{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(er), pod)).To(Succeed())
		Expect(pod.DeletionTimestamp.IsZero()).To(BeTrue())
	})

	It("says why a pod doesn't start, and gives the runner up after the timeout", func() {
		er := newRunner("linux-stuck", "handle-13")
		er.Spec.PodStartTimeout.Duration = 2 * time.Second
		Expect(k8sClient.Create(ctx, er)).To(Succeed())
		_, err := reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())

		pod := &corev1.Pod{}
		setWaiting := func(phase corev1.PodPhase, reason string) {
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(er), pod)).To(Succeed())
			pod.Status.Phase = phase
			pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
				Name:  RunnerContainerName,
				State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason, Message: "no such image"}},
			}}
			Expect(k8sClient.Status().Update(ctx, pod)).To(Succeed())
		}
		condition := func() *metav1.Condition {
			return meta.FindStatusCondition(get(er).Status.Conditions, ConditionPodStarted)
		}
		check := func() {
			_, err := reconcileRunner(er)
			Expect(err).NotTo(HaveOccurred())
		}

		setWaiting(corev1.PodPending, "ContainerCreating")
		check()
		Expect(condition()).To(BeNil(), "just starting")

		setWaiting(corev1.PodPending, "ImagePullBackOff")
		check()
		Expect(condition().Status).To(Equal(metav1.ConditionFalse))
		Expect(condition().Reason).To(Equal("ImagePullBackOff"))
		Expect(condition().Message).To(ContainSubstring("no such image"))

		setWaiting(corev1.PodRunning, "ImagePullBackOff")
		check()
		Expect(condition()).To(BeNil(), "started")

		setWaiting(corev1.PodPending, "ImagePullBackOff")
		pod.Status.ContainerStatuses[0].Name = "extra"
		pod.Status.ContainerStatuses = append(pod.Status.ContainerStatuses, corev1.ContainerStatus{
			Name: RunnerContainerName, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		})
		Expect(k8sClient.Status().Update(ctx, pod)).To(Succeed())
		time.Sleep(er.Spec.PodStartTimeout.Duration)
		check()
		Expect(get(er).Status.Phase).NotTo(Equal(actionsv1alpha1.EphemeralRunnerFailed), "the runner works")

		setWaiting(corev1.PodPending, "ImagePullBackOff")
		Eventually(func() string {
			check()
			return get(er).Status.Reason
		}, "10s", "200ms").Should(Equal("PodNotStarted"))
		got := get(er)
		Expect(got.Status.Phase).To(Equal(actionsv1alpha1.EphemeralRunnerFailed))
		Expect(got.Status.Message).To(ContainSubstring("ImagePullBackOff: container runner: no such image"))
		err = k8sClient.Get(ctx, client.ObjectKeyFromObject(er), pod)
		Expect(apierrors.IsNotFound(err) || err == nil && !pod.DeletionTimestamp.IsZero()).To(BeTrue(), "the pod is being deleted")
	})

	DescribeTable("podStartProblem", func(status corev1.PodStatus, want string) {
		reason, _ := podStartProblem(&corev1.Pod{Status: status})
		Expect(reason).To(Equal(want))
	},
		Entry("nothing known yet", corev1.PodStatus{}, ""),
		Entry("no node", corev1.PodStatus{Conditions: []corev1.PodCondition{{
			Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: "Unschedulable",
		}}}, "Unschedulable"),
		Entry("the Docker sidecar crashes", corev1.PodStatus{
			InitContainerStatuses: []corev1.ContainerStatus{{
				State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
			}},
			ContainerStatuses: []corev1.ContainerStatus{{
				State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "PodInitializing"}},
			}},
		}, "CrashLoopBackOff"),
	)

	It("lets the pod tell how a runner ended that Forgejo has already removed", func() {
		er := newRunner("linux-sidecar", "handle-12")
		Expect(k8sClient.Create(ctx, er)).To(Succeed())
		_, err := reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())
		fake.removeRunner(1)

		// The runner has exited, the dind sidecar is still stopping.
		pod := &corev1.Pod{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(er), pod)).To(Succeed())
		pod.Status.Phase = corev1.PodRunning
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name:  RunnerContainerName,
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1}},
		}}
		Expect(k8sClient.Status().Update(ctx, pod)).To(Succeed())
		_, err = reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())
		Expect(get(er).Status.Phase).To(Equal(actionsv1alpha1.EphemeralRunnerRegistered))

		setPodPhase(er, corev1.PodFailed, 1)
		_, err = reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())
		Expect(get(er).Status.Reason).To(Equal("RunnerFailed"))
	})

	It("leaves the job alone when Forgejo answers 404 to everything", func() {
		er := newRunner("linux-proxy1", "handle-13")
		Expect(k8sClient.Create(ctx, er)).To(Succeed())
		_, err := reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())

		setPodPhase(er, corev1.PodRunning, 0)
		fake.setNotFound(true)
		_, err = reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())
		Expect(get(er).Status.Phase).To(Equal(actionsv1alpha1.EphemeralRunnerRegistered))
	})

	DescribeTable("waits for the leftovers of an earlier runner with the same name",
		func(name string, first, last client.Object) {
			old := newRunner(name, "handle-11")
			Expect(k8sClient.Create(ctx, old)).To(Succeed())
			_, err := reconcileRunner(old)
			Expect(err).NotTo(HaveOccurred())
			Expect(k8sClient.Delete(ctx, old)).To(Succeed())
			_, err = reconcileRunner(old)
			Expect(err).NotTo(HaveOccurred())

			// envtest has no garbage collector, so the old runner's Secret and pod stay.
			er := newRunner(name, "handle-11")
			Expect(k8sClient.Create(ctx, er)).To(Succeed())
			for _, leftover := range []client.Object{first, last} {
				_, err = reconcileRunner(er)
				Expect(err).To(HaveOccurred())
				Expect(get(er).Status.Reason).To(Equal("NameTaken"))
				Expect(fake.registered()).To(Equal(1))
				leftover.SetName(name)
				leftover.SetNamespace(namespace)
				Expect(k8sClient.Delete(ctx, leftover, client.GracePeriodSeconds(0))).To(Succeed())
			}
			_, err = reconcileRunner(er)
			Expect(err).NotTo(HaveOccurred())
			Expect(get(er).Status.RunnerID).To(BeEquivalentTo(2))
		},
		Entry("the pod goes last", "linux-again1", &corev1.Secret{}, &corev1.Pod{}),
		Entry("the Secret goes last", "linux-again2", &corev1.Pod{}, &corev1.Secret{}),
	)

	It("deletes the Forgejo registration on deletion", func() {
		er := newRunner("linux-del01", "handle-5")
		Expect(k8sClient.Create(ctx, er)).To(Succeed())
		_, err := reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Delete(ctx, er)).To(Succeed())
		_, err = reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())
		Expect(fake.wasDeleted(1)).To(BeTrue())
		err = k8sClient.Get(ctx, client.ObjectKeyFromObject(er), &actionsv1alpha1.EphemeralRunner{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), fmt.Sprintf("still there: %v", err))
	})

	It("lets go once the token Secret is gone", func() {
		er := newRunner("linux-orph1", "handle-6")
		Expect(k8sClient.Create(ctx, er)).To(Succeed())
		_, err := reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "forgejo-token", Namespace: namespace}})).To(Succeed())
		Expect(k8sClient.Delete(ctx, er)).To(Succeed())
		_, err = reconcileRunner(er)
		Expect(err).NotTo(HaveOccurred())
		err = k8sClient.Get(ctx, client.ObjectKeyFromObject(er), &actionsv1alpha1.EphemeralRunner{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue())
	})

	It("reports a Degraded condition and retries when Forgejo refuses the registration", func() {
		fake.failRegister = true
		er := newRunner("linux-err01", "handle-7")
		Expect(k8sClient.Create(ctx, er)).To(Succeed())
		_, err := reconcileRunner(er)
		Expect(err).To(HaveOccurred())

		got := get(er)
		Expect(got.Status.Phase).To(Equal(actionsv1alpha1.EphemeralRunnerPending))
		Expect(got.Status.Reason).To(Equal("RegistrationFailed"))
		Expect(got.Status.Conditions).To(ContainElement(HaveField("Type", "Degraded")))
	})
})

// podlessClient is a cache that has no pods yet.
type podlessClient struct{ client.Client }

func (c podlessClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*corev1.Pod); ok {
		return apierrors.NewNotFound(corev1.Resource("pods"), key.Name)
	}
	return c.Client.Get(ctx, key, obj, opts...)
}
