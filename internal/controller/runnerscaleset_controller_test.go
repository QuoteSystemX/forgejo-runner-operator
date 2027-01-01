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

// staleClient lists runners as they were some time ago.
type staleClient struct {
	client.Client
	runners []actionsv1alpha1.EphemeralRunner
}

func (c staleClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if l, ok := list.(*actionsv1alpha1.EphemeralRunnerList); ok {
		for _, er := range c.runners {
			l.Items = append(l.Items, *er.DeepCopy())
		}
		return nil
	}
	return c.Client.List(ctx, list, opts...)
}

var _ = Describe("RunnerScaleSet controller", func() {
	var (
		ctx        context.Context
		fake       *fakeForgejo
		reconciler *RunnerScaleSetReconciler
		namespace  string
		now        time.Time
	)

	newScaleSet := func(minRunners, maxRunners int32) *actionsv1alpha1.RunnerScaleSet {
		return &actionsv1alpha1.RunnerScaleSet{
			ObjectMeta: metav1.ObjectMeta{Name: "linux", Namespace: namespace},
			Spec: actionsv1alpha1.RunnerScaleSetSpec{
				RunnerTemplate: actionsv1alpha1.RunnerTemplate{
					Forgejo: actionsv1alpha1.ForgejoConfig{
						URL:            fake.URL,
						Scope:          actionsv1alpha1.ForgejoScope{Kind: actionsv1alpha1.ScopeInstance},
						TokenSecretRef: actionsv1alpha1.SecretKeyRef{Name: "forgejo-token"},
					},
					Labels: []string{"docker:docker://node:24"},
				},
				MinRunners: minRunners,
				MaxRunners: maxRunners,
			},
		}
	}

	job := func(id int64, handle string, runsOn ...string) forgejo.Job {
		if len(runsOn) == 0 {
			runsOn = []string{"docker"}
		}
		return forgejo.Job{ID: id, Handle: handle, Status: forgejo.JobStatusWaiting, RunsOn: runsOn}
	}

	reconcileSet := func(rss *actionsv1alpha1.RunnerScaleSet) reconcile.Result {
		res, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(rss)})
		Expect(err).NotTo(HaveOccurred())
		return res
	}

	runners := func() []actionsv1alpha1.EphemeralRunner {
		var list actionsv1alpha1.EphemeralRunnerList
		Expect(k8sClient.List(ctx, &list, client.InNamespace(namespace))).To(Succeed())
		var live []actionsv1alpha1.EphemeralRunner
		for _, er := range list.Items {
			if er.DeletionTimestamp.IsZero() {
				live = append(live, er)
			}
		}
		return live
	}

	runnerHandles := func() []string {
		var out []string
		for _, er := range runners() {
			out = append(out, er.Spec.JobHandle)
		}
		return out
	}

	setPhase := func(name string, phase actionsv1alpha1.EphemeralRunnerPhase, runnerID int64) {
		er := &actionsv1alpha1.EphemeralRunner{}
		Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, er)).To(Succeed())
		er.Status.Phase = phase
		er.Status.RunnerID = runnerID
		Expect(k8sClient.Status().Update(ctx, er)).To(Succeed())
	}

	BeforeEach(func() {
		ctx = context.Background()
		fake = newFakeForgejo()
		DeferCleanup(fake.Close)
		now = time.Now()

		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "rss-"}}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		namespace = ns.Name
		Expect(k8sClient.Create(ctx, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "forgejo-token", Namespace: namespace},
			StringData: map[string]string{"token": "test-token"},
		})).To(Succeed())

		reconciler = &RunnerScaleSetReconciler{
			Client: k8sClient, Scheme: k8sClient.Scheme(),
			Now: func() time.Time { return now },
		}
	})

	It("creates one runner per waiting job it can serve, bound to the job's handle", func() {
		rss := newScaleSet(0, 10)
		Expect(k8sClient.Create(ctx, rss)).To(Succeed())
		fake.setJobs(job(1, "h-1"), job(2, "h-2"), job(3, "h-gpu", "docker", "gpu"))

		res := reconcileSet(rss)
		Expect(res.RequeueAfter).To(Equal(3 * time.Second))
		Expect(runnerHandles()).To(ConsistOf("h-1", "h-2"))

		er := runners()[0]
		Expect(er.Name).To(HavePrefix("linux-"))
		Expect(er.Spec.ScaleSetName).To(Equal("linux"))
		Expect(er.Spec.Labels).To(Equal(rss.Spec.Labels))
		Expect(er.Spec.Forgejo.URL).To(Equal(fake.URL))
		Expect(er.Labels).To(HaveKeyWithValue(LabelScaleSet, "linux"))
		Expect(metav1.IsControlledBy(&er, rss)).To(BeTrue())

		got := &actionsv1alpha1.RunnerScaleSet{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(rss), got)).To(Succeed())
		Expect(got.Status.WaitingJobs).To(BeEquivalentTo(2))
		Expect(got.Status.CurrentRunners).To(BeEquivalentTo(2))
		Expect(meta.IsStatusConditionTrue(got.Status.Conditions, ConditionReady)).To(BeTrue())
	})

	Describe("sharing slots", func() {
		var rss, gpu *actionsv1alpha1.RunnerScaleSet
		member := func(name, group string, maxRunners int32) *actionsv1alpha1.RunnerScaleSet {
			set := newScaleSet(0, maxRunners)
			set.Name, set.Spec.Labels = name, []string{name + ":docker://node:24"}
			set.Spec.SlotSharing = &actionsv1alpha1.SlotSharing{Group: group}
			Expect(k8sClient.Create(ctx, set)).To(Succeed())
			return set
		}
		gpuJobs := func() []forgejo.Job {
			return []forgejo.Job{job(11, "g-1", "gpu"), job(12, "g-2", "gpu"), job(13, "g-3", "gpu"), job(14, "g-4", "gpu")}
		}

		BeforeEach(func() {
			rss, gpu = member("docker", "node", 1), member("gpu", "node", 2)
			fake.setJobs(job(1, "h-1"), job(2, "h-2"), job(3, "h-3"), job(4, "h-4"))
		})

		It("uses what other sets of the group leave free", func() {
			reconcileSet(rss)
			Expect(runnerHandles()).To(ConsistOf("h-1"), "the other set has not been polled yet")
			reconcileSet(gpu)
			reconcileSet(rss)
			Expect(runnerHandles()).To(ConsistOf("h-1", "h-2", "h-3"))
		})

		It("counts only sets of the group that stay", func() {
			reconcileSet(member("other", "elsewhere", 1))
			leaving := member("leaving", "node", 1)
			reconcileSet(leaving)
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(leaving), leaving)).To(Succeed())
			leaving.Finalizers = []string{"test.example/hold"}
			Expect(k8sClient.Update(ctx, leaving)).To(Succeed())
			DeferCleanup(func() {
				leaving.Finalizers = nil
				Expect(k8sClient.Update(ctx, leaving)).To(Succeed())
			})
			Expect(k8sClient.Delete(ctx, leaving)).To(Succeed())
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(leaving), leaving)).To(Succeed())
			reconcileSet(gpu)
			reconcileSet(rss)
			Expect(runnerHandles()).To(ConsistOf("h-1", "h-2", "h-3"))
		})

		It("gives slots back when its runners end while Forgejo is away", func() {
			reconcileSet(gpu)
			reconcileSet(rss)
			Expect(runners()).To(HaveLen(3))
			fake.setJobs(gpuJobs()...)
			reconcileSet(gpu)
			Expect(runners()).To(HaveLen(3), "docker has all slots")

			for _, er := range runners() {
				setPhase(er.Name, actionsv1alpha1.EphemeralRunnerSucceeded, 0)
			}
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(rss), rss)).To(Succeed())
			rss.Spec.Forgejo.TokenSecretRef.Name = "missing"
			Expect(k8sClient.Update(ctx, rss)).To(Succeed())
			reconcileSet(rss)
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(rss), rss)).To(Succeed())
			Expect(rss.Status.CurrentRunners).To(BeZero())
			reconcileSet(gpu)
			Expect(runnerHandles()).To(ContainElements("g-1", "g-2"))
		})

		It("forgets a set that stops sharing", func() {
			reconcileSet(gpu)
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(gpu), gpu)).To(Succeed())
			sharing := gpu.Spec.SlotSharing
			gpu.Spec.SlotSharing = nil
			Expect(k8sClient.Update(ctx, gpu)).To(Succeed())
			reconcileSet(gpu)
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(gpu), gpu)).To(Succeed())
			gpu.Spec.SlotSharing = sharing
			Expect(k8sClient.Update(ctx, gpu)).To(Succeed())
			reconcileSet(rss)
			Expect(runnerHandles()).To(ConsistOf("h-1"), "it may have started runners")
		})

		It("forgets a deleted set", func() {
			reconcileSet(gpu)
			Expect(k8sClient.Delete(ctx, gpu)).To(Succeed())
			reconcileSet(gpu)
			member("gpu", "node", 2)
			reconcileSet(rss)
			Expect(runnerHandles()).To(ConsistOf("h-1"), "the new set may have runners")
		})
	})

	It("does not create a second runner for the same job", func() {
		rss := newScaleSet(0, 10)
		Expect(k8sClient.Create(ctx, rss)).To(Succeed())
		fake.setJobs(job(1, "h-1"))
		reconcileSet(rss)
		reconcileSet(rss)
		Expect(runners()).To(HaveLen(1))
	})

	It("stops at maxRunners, oldest jobs first", func() {
		rss := newScaleSet(0, 2)
		Expect(k8sClient.Create(ctx, rss)).To(Succeed())
		fake.setJobs(job(3, "h-3"), job(1, "h-1"), job(2, "h-2"))
		reconcileSet(rss)
		Expect(runnerHandles()).To(ConsistOf("h-1", "h-2"))
	})

	It("keeps minRunners idle runners", func() {
		rss := newScaleSet(2, 10)
		Expect(k8sClient.Create(ctx, rss)).To(Succeed())
		reconcileSet(rss)
		var names []string
		for _, er := range runners() {
			Expect(er.Spec.JobHandle).To(BeEmpty())
			names = append(names, er.Name)
		}
		Expect(names).To(ConsistOf("linux-idle-0", "linux-idle-1"))
	})

	It("retires idle runners", func() {
		rss := newScaleSet(1, 10)
		Expect(k8sClient.Create(ctx, rss)).To(Succeed())
		reconcileSet(rss)
		Expect(runners()).To(HaveLen(1))

		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(rss), rss)).To(Succeed())
		rss.Spec.MinRunners = 0
		Expect(k8sClient.Update(ctx, rss)).To(Succeed())
		reconcileSet(rss)
		Expect(runners()).To(BeEmpty())
	})

	It("deletes runners that finished their job", func() {
		rss := newScaleSet(0, 10)
		Expect(k8sClient.Create(ctx, rss)).To(Succeed())
		fake.setJobs(job(1, "h-1"))
		reconcileSet(rss)
		name := runners()[0].Name

		fake.setJobs()
		setPhase(name, actionsv1alpha1.EphemeralRunnerSucceeded, 0)
		reconcileSet(rss)
		Expect(runners()).To(BeEmpty())
	})

	It("deletes a bound runner that lost its job, but not one that is running it", func() {
		rss := newScaleSet(0, 10)
		Expect(k8sClient.Create(ctx, rss)).To(Succeed())
		fake.setJobs(job(1, "h-lost"), job(2, "h-busy"))
		reconcileSet(rss)
		lost, busy := boundRunnerName("linux", "h-lost"), boundRunnerName("linux", "h-busy")
		lostID, busyID := fake.addRunner(lost, ""), fake.addRunner(busy, "")
		setPhase(lost, actionsv1alpha1.EphemeralRunnerRegistered, lostID)
		setPhase(busy, actionsv1alpha1.EphemeralRunnerRegistered, busyID)

		// Both jobs leave the queue. Forgejo says one runner is busy; its
		// EphemeralRunner just hasn't noticed yet.
		fake.setJobs()
		fake.setRunnerStatus(busyID, "active")

		By("waiting out the grace period first")
		reconcileSet(rss)
		Expect(runners()).To(HaveLen(2))

		now = now.Add(boundRunnerGrace + time.Second)
		reconcileSet(rss)
		Expect(runners()).To(HaveLen(1))
		Expect(runners()[0].Name).To(Equal(busy))
	})

	It("gives a job to an idle runner, and starts another one", func() {
		rss := newScaleSet(1, 3)
		Expect(k8sClient.Create(ctx, rss)).To(Succeed())
		reconcileSet(rss)

		fake.setJobs(job(1, "h-1"))
		reconcileSet(rss)
		Expect(runnerHandles()).To(ConsistOf("h-1", ""))
		er := &actionsv1alpha1.EphemeralRunner{}
		Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: namespace, Name: "linux-idle-0"}, er)).To(Succeed())
		Expect(er.Spec.JobHandle).To(Equal("h-1"))
		Expect(er.Spec.JobID).To(BeEquivalentTo(1))
		Expect(jobAssigned(er)).To(BeTemporally("~", now, time.Second))
		Expect(er.Annotations).To(HaveKey(AnnotationJobFirstSeen))

		reconcileSet(rss)
		Expect(runnerHandles()).To(ConsistOf("h-1", ""))
	})

	It("gives a job once, whatever the cache shows", func() {
		rss := newScaleSet(2, 5)
		Expect(k8sClient.Create(ctx, rss)).To(Succeed())
		reconcileSet(rss)
		fake.setJobs(job(1, "h-1"))
		reconcileSet(rss)
		Expect(runnerHandles()).To(ConsistOf("h-1", "", ""))

		// The next reconcile sees idle-0 without its job, and idle-1 ready.
		stale := runners()
		for i := range stale {
			stale[i].Spec.JobHandle = ""
			if stale[i].Name == "linux-idle-1" {
				meta.SetStatusCondition(&stale[i].Status.Conditions, metav1.Condition{
					Type: ConditionWaitingForJob, Status: metav1.ConditionTrue, Reason: reasonIdle,
				})
			}
		}
		reconciler.Client = staleClient{k8sClient, stale}
		reconcileSet(rss)
		Expect(runnerHandles()).To(ConsistOf("h-1", "", ""))
	})

	It("leaves a runner alone that only looks idle", func() {
		rss := newScaleSet(1, 1)
		Expect(k8sClient.Create(ctx, rss)).To(Succeed())
		reconcileSet(rss)
		stale := runners()
		fake.setJobs(job(1, "h-1"))
		reconcileSet(rss)
		reconciler.Client = staleClient{k8sClient, stale}

		reconciler.jobs = jobTracker{} // as after a restart
		fake.setJobs(job(2, "h-2"))    // h-1 has just started
		reconcileSet(rss)
		Expect(runnerHandles()).To(ConsistOf("h-1"))

		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(rss), rss)).To(Succeed())
		rss.Spec.MinRunners = 0
		Expect(k8sClient.Update(ctx, rss)).To(Succeed())
		fake.setJobs()
		now = now.Add(2 * boundRunnerGrace) // the operator has forgotten h-1
		reconcileSet(rss)
		Expect(runnerHandles()).To(ConsistOf("h-1"))
	})

	It("gives the slot of a job Forgejo holds back to another job", func() {
		rss := newScaleSet(0, 1)
		Expect(k8sClient.Create(ctx, rss)).To(Succeed())
		fake.setJobs(job(1, "h-held"))
		reconcileSet(rss)
		held := boundRunnerName("linux", "h-held")
		id := fake.addRunner(held, "")
		er := &actionsv1alpha1.EphemeralRunner{}
		Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: namespace, Name: held}, er)).To(Succeed())
		er.Status.Phase = actionsv1alpha1.EphemeralRunnerRegistered
		er.Status.RunnerID = id
		meta.SetStatusCondition(&er.Status.Conditions, metav1.Condition{
			Type: ConditionWaitingForJob, Status: metav1.ConditionTrue, Reason: "Online",
		})
		Expect(k8sClient.Status().Update(ctx, er)).To(Succeed())

		now = now.Add(time.Minute)
		reconcileSet(rss)
		Expect(runnerHandles()).To(ConsistOf("h-held"))

		fake.setJobs(job(1, "h-held"), job(2, "h-other"))
		reconcileSet(rss)
		Expect(fake.wasDeleted(id)).To(BeTrue())
		reconcileSet(rss)
		Expect(runnerHandles()).To(ConsistOf("h-other"))
	})

	It("keeps the old runner of a held job that has just been given to it", func() {
		rss := newScaleSet(0, 1)
		Expect(k8sClient.Create(ctx, rss)).To(Succeed())
		held := job(1, "h-held")
		fake.setJobs(held)
		reconcileSet(rss)
		name := boundRunnerName("linux", "h-held")
		setPhase(name, actionsv1alpha1.EphemeralRunnerRegistered, fake.addRunner(name, ""))
		now = now.Add(time.Hour)
		reconcileSet(rss)

		// The runner hasn't reported on the job yet: Forgejo still says idle.
		held.Status = "running"
		fake.setJobs(held)
		now = now.Add(time.Minute)
		reconcileSet(rss)
		Expect(runnerHandles()).To(ConsistOf("h-held"))
	})

	It("deletes orphaned registrations it made, and nothing else", func() {
		rss := newScaleSet(0, 10)
		Expect(k8sClient.Create(ctx, rss)).To(Succeed())
		marker := ManagedByPrefix + namespace + "/linux"
		orphan := fake.addRunner("linux-gone", marker)
		other := fake.addRunner("static-runner", "")
		otherSet := fake.addRunner("other-x", ManagedByPrefix+namespace+"/other")

		reconcileSet(rss)
		Expect(fake.wasDeleted(orphan)).To(BeTrue())
		Expect(fake.wasDeleted(other)).To(BeFalse())
		Expect(fake.wasDeleted(otherSet)).To(BeFalse())
	})

	Describe("the entry that keeps the labels online", func() {
		entryID := func() int64 {
			GinkgoHelper()
			entries := fake.permanent()
			Expect(entries).To(HaveLen(1))
			for id := range entries {
				return id
			}
			return 0
		}

		It("is registered once and reports less than a minute apart, without a runner", func() {
			rss := newScaleSet(0, 10)
			Expect(k8sClient.Create(ctx, rss)).To(Succeed())
			reconcileSet(rss)
			id := entryID()
			Expect(fake.permanent()[id]).To(Equal([]string{"docker"}))
			Expect(runners()).To(BeEmpty())

			reconcileSet(rss)
			Expect(fake.declareCount()).To(Equal(1))
			now = now.Add(presenceInterval)
			reconcileSet(rss)
			Expect(fake.declareCount()).To(Equal(2))
			// The orphan sweep leaves it alone.
			now = now.Add(orphanSweepInterval)
			reconcileSet(rss)
			Expect(entryID()).To(Equal(id))
		})

		It("reports changed labels", func() {
			rss := newScaleSet(0, 10)
			Expect(k8sClient.Create(ctx, rss)).To(Succeed())
			reconcileSet(rss)
			id := entryID()
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(rss), rss)).To(Succeed())
			rss.Spec.Labels = []string{"big:host"}
			Expect(k8sClient.Update(ctx, rss)).To(Succeed())
			now = now.Add(presenceInterval)
			reconcileSet(rss)
			Expect(fake.permanent()).To(Equal(map[int64][]string{id: {"big"}}))
		})

		It("shows the current maximum in its name", func() {
			rss := newScaleSet(0, 10)
			Expect(k8sClient.Create(ctx, rss)).To(Succeed())
			reconcileSet(rss)
			old := entryID()
			entry, _ := fake.runner(old)
			Expect(entry.Name).To(Equal("linux (max 10)"))

			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(rss), rss)).To(Succeed())
			rss.Spec.MaxRunners = 3
			Expect(k8sClient.Update(ctx, rss)).To(Succeed())
			reconcileSet(rss)
			Expect(fake.wasDeleted(old)).To(BeTrue())
			entry, _ = fake.runner(entryID())
			Expect(entry.Name).To(Equal("linux (max 3)"))
		})

		It("is registered again after someone deleted it in Forgejo", func() {
			rss := newScaleSet(0, 10)
			Expect(k8sClient.Create(ctx, rss)).To(Succeed())
			reconcileSet(rss)
			id := entryID()
			fake.removeRunner(id)
			now = now.Add(presenceInterval)
			reconcileSet(rss)
			Expect(fake.permanent()).To(BeEmpty())
			now = now.Add(presenceInterval)
			reconcileSet(rss)
			Expect(entryID()).NotTo(Equal(id))
		})

		It("is replaced by a new operator process", func() {
			rss := newScaleSet(0, 10)
			Expect(k8sClient.Create(ctx, rss)).To(Succeed())
			reconcileSet(rss)
			old := entryID()
			reconciler = &RunnerScaleSetReconciler{
				Client: k8sClient, Scheme: k8sClient.Scheme(), Now: func() time.Time { return now },
			}
			reconcileSet(rss)
			Expect(fake.wasDeleted(old)).To(BeTrue())
			Expect(entryID()).NotTo(Equal(old))
		})

		It("moves with the scale set to another Forgejo", func() {
			rss := newScaleSet(0, 10)
			Expect(k8sClient.Create(ctx, rss)).To(Succeed())
			reconcileSet(rss)
			old, oldID := fake, entryID()
			fake = newFakeForgejo()
			DeferCleanup(fake.Close)
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(rss), rss)).To(Succeed())
			rss.Spec.Forgejo.URL = fake.URL
			Expect(k8sClient.Update(ctx, rss)).To(Succeed())
			reconcileSet(rss)
			Expect(old.wasDeleted(oldID)).To(BeTrue())
			Expect(fake.permanent()[entryID()]).To(Equal([]string{"docker"}))
		})

		It("goes with the scale set, even if Forgejo is away at first", func() {
			rss := newScaleSet(0, 10)
			Expect(k8sClient.Create(ctx, rss)).To(Succeed())
			reconcileSet(rss)
			Expect(k8sClient.Delete(ctx, rss)).To(Succeed())
			fake.setForbid(true)
			Expect(reconcileSet(rss).RequeueAfter).To(Equal(time.Minute))
			fake.setForbid(false)
			Expect(reconcileSet(rss).RequeueAfter).To(BeZero())
			Expect(fake.permanent()).To(BeEmpty())
		})

		It("retries a failed report at the next poll, but only once", func() {
			rss := newScaleSet(0, 10)
			Expect(k8sClient.Create(ctx, rss)).To(Succeed())
			fake.setDeclareCode(502)
			reconcileSet(rss)
			id := entryID()
			reconcileSet(rss)
			fake.setDeclareCode(0)
			reconcileSet(rss)
			Expect(fake.declareCount()).To(BeZero())
			now = now.Add(presenceInterval)
			reconcileSet(rss)
			Expect(fake.permanent()).To(Equal(map[int64][]string{id: {"docker"}}))

			fake.setDeclareCode(502)
			now = now.Add(presenceInterval)
			reconcileSet(rss)
			fake.setDeclareCode(0)
			reconcileSet(rss)
			Expect(fake.declareCount()).To(Equal(2))
		})

		It("doesn't pile up entries when Forgejo refuses each new one", func() {
			rss := newScaleSet(0, 10)
			Expect(k8sClient.Create(ctx, rss)).To(Succeed())
			fake.setDeclareCode(401)
			for range 10 {
				reconcileSet(rss)
				now = now.Add(presenceInterval)
			}
			Expect(fake.registered()).To(Equal(1))
			Expect(fake.permanent()).To(BeEmpty())

			fake.setDeclareCode(0)
			now = now.Add(presenceBackoff)
			reconcileSet(rss)
			Expect(fake.permanent()[entryID()]).To(Equal([]string{"docker"}))
		})

		It("doesn't stop runners when it can't be registered", func() {
			rss := newScaleSet(1, 10)
			Expect(k8sClient.Create(ctx, rss)).To(Succeed())
			fake.failRegister = true
			reconcileSet(rss)
			Expect(runners()).To(HaveLen(1))
		})
	})

	It("reports why Forgejo refused, and keeps polling", func() {
		rss := newScaleSet(0, 10)
		Expect(k8sClient.Create(ctx, rss)).To(Succeed())
		fake.setForbid(true)

		res := reconcileSet(rss)
		Expect(res.RequeueAfter).To(Equal(3 * time.Second))
		got := &actionsv1alpha1.RunnerScaleSet{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(rss), got)).To(Succeed())
		cond := meta.FindStatusCondition(got.Status.Conditions, ConditionReady)
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Message).To(ContainSubstring("owner of the scope"))
		Expect(runners()).To(BeEmpty())
	})

	It("publishes its counts as metrics, and drops them when deleted", func() {
		rss := newScaleSet(1, 3)
		Expect(k8sClient.Create(ctx, rss)).To(Succeed())
		fake.setJobs(job(1, "h-1"), job(2, "h-2"))
		reconcileSet(rss)

		Expect(testutil.ToFloat64(scaleSetWaitingJobs.WithLabelValues(namespace, "linux"))).To(Equal(2.0))
		Expect(testutil.ToFloat64(scaleSetRunners.WithLabelValues(namespace, "linux", "idle"))).To(Equal(3.0))
		Expect(testutil.ToFloat64(scaleSetRunners.WithLabelValues(namespace, "linux", "running"))).To(Equal(0.0))
		Expect(testutil.ToFloat64(scaleSetMinRunners.WithLabelValues(namespace, "linux"))).To(Equal(1.0))
		Expect(testutil.ToFloat64(scaleSetMaxRunners.WithLabelValues(namespace, "linux"))).To(Equal(3.0))
		Expect(testutil.ToFloat64(scaleSetReady.WithLabelValues(namespace, "linux"))).To(Equal(1.0))
		Expect(testutil.ToFloat64(forgejoRequests.WithLabelValues("list_jobs", "200"))).To(BeNumerically(">", 0))

		By("reporting not ready when Forgejo refuses")
		fake.setForbid(true)
		reconcileSet(rss)
		Expect(testutil.ToFloat64(scaleSetReady.WithLabelValues(namespace, "linux"))).To(Equal(0.0))

		By("forgetting the set once it is gone")
		Expect(k8sClient.Delete(ctx, rss)).To(Succeed())
		reconcileSet(rss)
		// DeleteLabelValues reports whether the series still existed.
		Expect(scaleSetWaitingJobs.DeleteLabelValues(namespace, "linux")).To(BeFalse())
		Expect(scaleSetRunners.DeleteLabelValues(namespace, "linux", "idle")).To(BeFalse())
		Expect(scaleSetReady.DeleteLabelValues(namespace, "linux")).To(BeFalse())
		Expect(reconciler.jobs.jobs).NotTo(HaveKey(client.ObjectKeyFromObject(rss)))
	})

	It("records when a job was first seen on the runner created for it", func() {
		rss := newScaleSet(0, 1)
		Expect(k8sClient.Create(ctx, rss)).To(Succeed())
		firstSeen := now
		fake.setJobs(job(1, "h-1"), job(2, "h-2"))
		reconcileSet(rss)
		Expect(runnerHandles()).To(ConsistOf("h-1"))

		By("binding the queued job once a slot frees up")
		setPhase(boundRunnerName("linux", "h-1"), actionsv1alpha1.EphemeralRunnerSucceeded, 0)
		fake.setJobs(job(2, "h-2"))
		now = now.Add(2 * time.Minute)
		reconcileSet(rss)
		Expect(runnerHandles()).To(ConsistOf("h-2"))
		Expect(runners()[0].Annotations).To(HaveKeyWithValue(
			AnnotationJobFirstSeen, firstSeen.UTC().Format(time.RFC3339)))
	})

	It("rejects names too long for runner names", func() {
		rss := newScaleSet(0, 1)
		rss.Name = "a-scale-set-name-that-is-far-too-long-for-runners"
		Expect(k8sClient.Create(ctx, rss)).NotTo(Succeed())
	})

	It("points its runners at the cache server, unless they have their own settings", func() {
		reconciler.CacheServerURL = testCacheRef.URL
		rss := newScaleSet(0, 10)
		Expect(k8sClient.Create(ctx, rss)).To(Succeed())
		fake.setJobs(job(1, "h-1"))
		reconcileSet(rss)
		Expect(runners()[0].Spec.Cache).To(Equal(testCacheRef))

		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(rss), rss)).To(Succeed())
		rss.Spec.Config = "cache:\n  enabled: false\n"
		Expect(k8sClient.Update(ctx, rss)).To(Succeed())
		fake.setJobs(job(1, "h-1"), job(2, "h-2"))
		reconcileSet(rss)
		Expect(runners()).To(ContainElement(HaveField("Spec.Cache", BeNil())))
	})
})
