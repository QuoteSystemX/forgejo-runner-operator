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
	"math"
	"net/http"
	"slices"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	actionsv1alpha1 "github.com/duchaineo1/forgejo-runner-operator/api/v1alpha1"
	"github.com/duchaineo1/forgejo-runner-operator/internal/forgejo"
)

const (
	// ConditionReady is True when Forgejo answers the scale set's queries.
	ConditionReady = "Ready"

	// boundRunnerGrace is how long a bound runner may go without its job, once
	// the job no longer waits, before it is checked for having lost it: the
	// time for Forgejo to hand the job over and for the runner to report it.
	boundRunnerGrace = 30 * time.Second

	// orphanSweepInterval is how often runners registered by this scale set
	// but known to no EphemeralRunner are deleted from Forgejo.
	orphanSweepInterval = 10 * time.Minute

	defaultPollInterval = 3 * time.Second
)

// RunnerScaleSetReconciler keeps one EphemeralRunner per waiting job a
// RunnerScaleSet can serve, plus minRunners idle ones, up to maxRunners.
type RunnerScaleSetReconciler struct {
	client.Client
	Scheme *runtime.Scheme
	// NewForgejoClient defaults to NewForgejoClient.
	NewForgejoClient ForgejoClientFactory
	// CacheServerURL is the cache server runners use. Empty means there is none.
	CacheServerURL string
	// Now defaults to time.Now.
	Now func() time.Time

	sweepMu   sync.Mutex
	lastSweep map[types.UID]time.Time

	jobs     jobTracker
	runs     runTracker
	presence presenceTracker
	slots    slotLedger
}

// +kubebuilder:rbac:groups=actions.quotesystemx.github.io,resources=runnerscalesets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=actions.quotesystemx.github.io,resources=runnerscalesets/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=actions.quotesystemx.github.io,resources=runnerscalesets/finalizers,verbs=update
// +kubebuilder:rbac:groups=actions.quotesystemx.github.io,resources=ephemeralrunners,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get

// Reconcile polls Forgejo for waiting jobs and sizes the runner pool to them.
func (r *RunnerScaleSetReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	var rss actionsv1alpha1.RunnerScaleSet
	if err := r.Get(ctx, req.NamespacedName, &rss); err != nil {
		if apierrors.IsNotFound(err) {
			return r.forget(ctx, req.NamespacedName), nil
		}
		return ctrl.Result{}, err
	}
	// Status is written with a merge patch: this controller is its only
	// writer, and EphemeralRunner events requeue the scale set often, so an
	// update with optimistic locking would mostly produce conflicts.
	statusBase := client.MergeFrom(rss.DeepCopy())
	if !rss.DeletionTimestamp.IsZero() {
		// EphemeralRunners are owned by the scale set: garbage collection
		// deletes them, and their finalizers deregister the runners.
		return r.forget(ctx, req.NamespacedName), nil
	}
	poll := rss.Spec.PollInterval.Duration
	if poll <= 0 {
		poll = defaultPollInterval
	}

	fc, err := r.forgejoClient(ctx, rss.Namespace, rss.Spec.Forgejo)
	if err != nil {
		return ctrl.Result{RequeueAfter: poll}, r.setNotReady(ctx, &rss, statusBase, "ForgejoUnavailable", err)
	}
	scope := forgejoScope(rss.Spec.Forgejo.Scope)
	names := labelNames(rss.Spec.Labels)

	jobs, err := fc.ListJobs(ctx, scope, names)
	if err != nil {
		return ctrl.Result{RequeueAfter: poll}, r.setNotReady(ctx, &rss, statusBase, "ListJobsFailed", explainAPIError(err))
	}
	servableJobs := slices.DeleteFunc(jobs, func(j forgejo.Job) bool { return !servable(j, names) })
	now := r.now()
	times := r.jobs.update(req.NamespacedName, servableJobs, now)
	source := runSourceKey(&rss)
	r.runs.see(req.NamespacedName, source, scope, servableJobs)
	rules := r.prioritize(ctx, fc, &rss, source, servableJobs, times, now)

	runners, err := r.listRunners(ctx, &rss)
	if err != nil {
		return ctrl.Result{}, err
	}
	showAssigned(runners, times)
	hash := templateHash(&rss.Spec.RunnerTemplate, runnerCacheRef(r.CacheServerURL, &rss.Spec.RunnerTemplate))
	grant, err := r.slotGrant(ctx, &rss)
	if err != nil {
		return ctrl.Result{}, err
	}
	plan := planScale(servableJobs, runners, times, int(rss.Spec.MinRunners), int(rss.Spec.MaxRunners), grant, hash,
		r.jobs.lastTurn(req.NamespacedName), now)

	// First: the shorter the time since Forgejo listed the job as waiting, the
	// less likely it is to hand the job over just before its runner goes.
	for _, er := range plan.Release {
		log.Info("deleting runner whose job Forgejo holds back: other jobs need its slot",
			"ephemeralRunner", er.Name, "jobId", er.Spec.JobID)
		if err := fc.DeleteRunner(ctx, scope, er.Status.RunnerID); err != nil {
			log.Error(err, "deleting the runner of a held job", "ephemeralRunner", er.Name)
			continue
		}
		r.jobs.markHeld(req.NamespacedName, er.Spec.JobHandle, now)
		if err := r.Delete(ctx, er); client.IgnoreNotFound(err) != nil {
			return ctrl.Result{}, err
		}
	}
	for _, er := range plan.Delete {
		if err := r.Delete(ctx, er); client.IgnoreNotFound(err) != nil {
			return ctrl.Result{}, err
		}
	}
	for _, er := range plan.Retire {
		// From a stale cache a runner may look idle that has a job.
		err := r.Delete(ctx, er, client.Preconditions{ResourceVersion: &er.ResourceVersion})
		if ignoreChanged(err) != nil {
			return ctrl.Result{}, err
		}
	}
	for _, er := range plan.CheckBound {
		lost, err := r.lostItsJob(ctx, fc, scope, er, times[er.Spec.JobHandle].gone, now)
		if err != nil {
			log.Error(err, "checking whether a runner lost its job", "ephemeralRunner", er.Name)
			continue
		}
		if lost {
			log.Info("deleting runner whose job is gone or was taken by another runner",
				"ephemeralRunner", er.Name, "jobId", er.Spec.JobID)
			if err := r.Delete(ctx, er); client.IgnoreNotFound(err) != nil {
				return ctrl.Result{}, err
			}
		}
	}
	// Before the sweep, which deletes the entry of an earlier operator process.
	presenceID := r.presence.keepOnline(ctx, fc, &rss, names, now)
	// Before runners are created: one that registers during the sweep is not in
	// the list the sweep goes by.
	if r.sweepDue(rss.UID, now) {
		if err := r.sweepOrphans(ctx, fc, scope, &rss, runners, presenceID); err != nil {
			log.Error(err, "sweeping orphaned runner registrations")
		}
	}

	if err := r.assignJobs(ctx, req.NamespacedName, plan.Assign, times, now); err != nil {
		return ctrl.Result{}, err
	}
	for _, j := range plan.BindJobs {
		if err := r.createRunner(ctx, &rss, boundRunnerName(rss.Name, j.Handle), hash, j, times[j.Handle]); err != nil {
			return ctrl.Result{}, err
		}
	}
	if plan.Turn {
		r.jobs.markTurn(req.NamespacedName, now)
	}
	for _, name := range idleRunnerNames(rss.Name, runners, plan.NewIdle) {
		if err := r.createRunner(ctx, &rss, name, hash, forgejo.Job{}, jobTimes{}); err != nil {
			return ctrl.Result{}, err
		}
	}

	// Last: runners must not wait for it.
	r.runs.readBlocked(ctx, fc, source, now)
	if c := r.runs.condition(source); c != nil {
		c.ObservedGeneration = rss.Generation
		meta.SetStatusCondition(&rss.Status.Conditions, *c)
	}
	r.queueBlocked(&plan, source, names, servableJobs, rules)

	created := len(plan.BindJobs) + plan.NewIdle
	rss.Status.WaitingJobs = clampInt32(plan.Waiting)
	rss.Status.CurrentRunners = clampInt32(plan.Current + created)
	rss.Status.RunningRunners = clampInt32(plan.Running)
	rss.Status.IdleRunners = rss.Status.CurrentRunners - rss.Status.RunningRunners
	rss.Status.Queue = plan.Queue
	rss.Status.LastPollTime = &metav1.Time{Time: now}
	rss.Status.ObservedGeneration = rss.Generation
	meta.SetStatusCondition(&rss.Status.Conditions, metav1.Condition{
		Type: ConditionReady, Status: metav1.ConditionTrue, Reason: "Polling",
		Message: "Forgejo answers job queries", ObservedGeneration: rss.Generation,
	})
	if err := r.Status().Patch(ctx, &rss, statusBase); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	recordScaleSetStatus(&rss)
	recordQueue(&rss, plan.Reasons)
	setScaleSetReady(&rss, true)
	return ctrl.Result{RequeueAfter: poll}, nil
}

// prioritize fills in the priority and repository of jobs in times. It returns
// the compiled rules.
func (r *RunnerScaleSetReconciler) prioritize(
	ctx context.Context, fc *forgejo.Client, rss *actionsv1alpha1.RunnerScaleSet, source string,
	jobs []forgejo.Job, times map[string]jobTimes, now time.Time,
) []priorityRule {
	rules, needRuns := compilePriorities(rss.Spec.Priorities)
	if needRuns {
		r.runs.readRuns(ctx, fc, source, now)
	}
	scope := forgejoScope(rss.Spec.Forgejo.Scope)
	for _, j := range jobs {
		if t, ok := times[j.Handle]; ok {
			t.repository = repositoryOf(j, scope)
			t.priority = jobPriority(rules, j, t.repository, r.runs.run(source, runKey{j.RepoID, j.RunID}))
			times[j.Handle] = t
		}
	}
	return rules
}

// queueBlocked adds to plan's queue the blocked jobs the set can serve. known
// are the jobs it already has: one of them may have been blocked a moment ago.
func (r *RunnerScaleSetReconciler) queueBlocked(
	plan *scalePlan, source string, names []string, known []forgejo.Job, rules []priorityRule,
) {
	jobs, repositories := r.runs.blocked(source)
	jobs = slices.DeleteFunc(jobs, func(j forgejo.Job) bool {
		return !servable(j, names) || slices.ContainsFunc(known, func(k forgejo.Job) bool { return k.ID == j.ID })
	})
	times := map[int64]jobTimes{}
	for _, j := range jobs {
		repository := repositories[j.ID]
		times[j.ID] = jobTimes{
			repository: repository,
			priority:   jobPriority(rules, j, repository, r.runs.run(source, runKey{j.RepoID, j.RunID})),
		}
	}
	plan.addBlocked(jobs, times)
}

// lostItsJob reports whether a bound runner, whose job is no longer waiting,
// will never run it: it is not busy in Forgejo, and has had time to start since
// it was given the job and since the job was last waiting (zero if unknown).
func (r *RunnerScaleSetReconciler) lostItsJob(
	ctx context.Context, fc *forgejo.Client, scope forgejo.Scope,
	er *actionsv1alpha1.EphemeralRunner, gone, now time.Time,
) (bool, error) {
	if now.Sub(jobAssigned(er)) < boundRunnerGrace || now.Sub(gone) < boundRunnerGrace {
		return false, nil
	}
	if er.Status.RunnerID == 0 {
		return true, nil // never got registered
	}
	runner, err := fc.GetRunner(ctx, scope, er.Status.RunnerID)
	switch {
	case forgejo.IsNotFound(err):
		// Forgejo deletes an ephemeral runner after its job: done.
		return true, nil
	case err != nil:
		return false, err
	}
	return runner.Status != forgejo.RunnerStatusActive, nil
}

// createRunner creates an EphemeralRunner with a deterministic name, so a
// reconcile working from a stale cache can't create a second runner for the
// same job or idle slot: the second create fails with AlreadyExists.
// An idle runner gets no job.
func (r *RunnerScaleSetReconciler) createRunner(
	ctx context.Context, rss *actionsv1alpha1.RunnerScaleSet, name, hash string, job forgejo.Job,
	times jobTimes,
) error {
	er := &actionsv1alpha1.EphemeralRunner{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: rss.Namespace,
			Labels: map[string]string{
				LabelScaleSet:     rss.Name,
				LabelTemplateHash: hash,
			},
		},
		Spec: actionsv1alpha1.EphemeralRunnerSpec{
			RunnerTemplate: *rss.Spec.RunnerTemplate.DeepCopy(),
			ScaleSetName:   rss.Name,
			TemplateHash:   hash,
			Cache:          runnerCacheRef(r.CacheServerURL, &rss.Spec.RunnerTemplate),
		},
	}
	if job.Handle != "" {
		setJob(er, job, times)
	}
	if err := controllerutil.SetControllerReference(rss, er, r.Scheme); err != nil {
		return err
	}
	if err := r.Create(ctx, er); err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("creating EphemeralRunner: %w", err)
	}
	return nil
}

// assignJobs gives idle runners their jobs.
func (r *RunnerScaleSetReconciler) assignJobs(
	ctx context.Context, key types.NamespacedName, assign []assignment, times map[string]jobTimes, now time.Time,
) error {
	for _, a := range assign {
		// The lock: from a stale cache a runner may look idle that has a job.
		base := client.MergeFromWithOptions(a.runner.DeepCopy(), client.MergeFromWithOptimisticLock{})
		setJob(a.runner, a.job, times[a.job.Handle])
		metav1.SetMetaDataAnnotation(&a.runner.ObjectMeta, AnnotationJobAssigned, now.UTC().Format(time.RFC3339))
		err := r.Patch(ctx, a.runner, base)
		if ignoreChanged(err) != nil {
			return fmt.Errorf("giving an idle EphemeralRunner a job: %w", err)
		}
		if err != nil {
			logf.FromContext(ctx).Info("the idle runner has changed, the job stays in the queue until the next poll",
				"ephemeralRunner", a.runner.Name, "jobId", a.job.ID)
			continue
		}
		r.jobs.markAssigned(key, a.job.Handle, a.runner.UID)
	}
	return nil
}

// ignoreChanged returns nil if err says that the object has changed or is gone.
func ignoreChanged(err error) error {
	if apierrors.IsConflict(err) {
		return nil
	}
	return client.IgnoreNotFound(err)
}

// showAssigned fills in the jobs that idle runners were given a moment ago,
// which the cache may not show yet: no other runner must get them too.
func showAssigned(runners []*actionsv1alpha1.EphemeralRunner, times map[string]jobTimes) {
	for handle, t := range times {
		for _, er := range runners {
			if er.Spec.JobHandle == "" && er.UID == t.runner {
				er.Spec.JobHandle = handle
			}
		}
	}
}

// setJob binds a runner to a job.
func setJob(er *actionsv1alpha1.EphemeralRunner, job forgejo.Job, times jobTimes) {
	er.Spec.JobHandle, er.Spec.JobID, er.Spec.JobRepository = job.Handle, job.ID, times.repository
	if !times.firstSeen.IsZero() {
		metav1.SetMetaDataAnnotation(&er.ObjectMeta, AnnotationJobFirstSeen, times.firstSeen.UTC().Format(time.RFC3339))
	}
	expectJobResult(er.Namespace, er.Spec.ScaleSetName, times.repository)
}

func (r *RunnerScaleSetReconciler) listRunners(
	ctx context.Context, rss *actionsv1alpha1.RunnerScaleSet,
) ([]*actionsv1alpha1.EphemeralRunner, error) {
	var list actionsv1alpha1.EphemeralRunnerList
	if err := r.List(ctx, &list, client.InNamespace(rss.Namespace),
		client.MatchingLabels{LabelScaleSet: rss.Name}); err != nil {
		return nil, err
	}
	out := make([]*actionsv1alpha1.EphemeralRunner, 0, len(list.Items))
	for i := range list.Items {
		if metav1.IsControlledBy(&list.Items[i], rss) {
			out = append(out, &list.Items[i])
		}
	}
	return out, nil
}

// sweepOrphans deletes runners this scale set registered that no
// EphemeralRunner knows about, e.g. after a crash between registering and
// recording the runner. Runners are named after their EphemeralRunner, and
// the EphemeralRunner exists before its runner is registered, so a runner
// whose name matches a live EphemeralRunner is never an orphan. Nor is
// presenceID, the entry that keeps the set's labels online.
func (r *RunnerScaleSetReconciler) sweepOrphans(
	ctx context.Context, fc *forgejo.Client, scope forgejo.Scope,
	rss *actionsv1alpha1.RunnerScaleSet, runners []*actionsv1alpha1.EphemeralRunner, presenceID int64,
) error {
	known := map[string]bool{}
	for _, er := range runners {
		known[er.Name] = true
	}
	registered, err := fc.ListRunners(ctx, scope)
	if err != nil {
		return err
	}
	marker := runnerDescription(rss.Namespace, rss.Name)
	for _, rn := range registered {
		if rn.Description != marker || known[rn.Name] || rn.ID == presenceID {
			continue
		}
		logf.FromContext(ctx).Info("deleting orphaned runner registration", "runnerId", rn.ID, "name", rn.Name)
		if err := fc.DeleteRunner(ctx, scope, rn.ID); err != nil {
			return err
		}
	}
	return nil
}

func (r *RunnerScaleSetReconciler) sweepDue(uid types.UID, now time.Time) bool {
	r.sweepMu.Lock()
	defer r.sweepMu.Unlock()
	if r.lastSweep == nil {
		r.lastSweep = map[types.UID]time.Time{}
	}
	if last, ok := r.lastSweep[uid]; ok && now.Sub(last) < orphanSweepInterval {
		return false
	}
	r.lastSweep[uid] = now
	return true
}

func (r *RunnerScaleSetReconciler) setNotReady(
	ctx context.Context, rss *actionsv1alpha1.RunnerScaleSet, base client.Patch, reason string, cause error,
) error {
	// Not an error log: this is an expected state (Forgejo down, a token
	// Secret not synced yet), retried every poll and reported in the Ready
	// condition. Error logs come with a stack trace, which buried the cause.
	logf.FromContext(ctx).Info("Forgejo unavailable, will retry", "reason", reason, "cause", cause.Error())
	meta.SetStatusCondition(&rss.Status.Conditions, metav1.Condition{
		Type: ConditionReady, Status: metav1.ConditionFalse, Reason: reason,
		Message: cause.Error(), ObservedGeneration: rss.Generation,
	})
	rss.Status.ObservedGeneration = rss.Generation
	// Runners end without Forgejo too, and sets that share slots wait for that.
	runners, err := r.listRunners(ctx, rss)
	if err != nil {
		return err
	}
	current, running := 0, 0
	for _, er := range runners {
		if er.DeletionTimestamp.IsZero() && !finished(er) {
			current++
			if er.Status.Phase == actionsv1alpha1.EphemeralRunnerRunning {
				running++
			}
		}
	}
	r.slots.settle(client.ObjectKeyFromObject(rss), current)
	rss.Status.CurrentRunners = clampInt32(current)
	rss.Status.RunningRunners = clampInt32(running)
	rss.Status.IdleRunners = rss.Status.CurrentRunners - rss.Status.RunningRunners
	recordScaleSetStatus(rss)
	setScaleSetReady(rss, false)
	if err := r.Status().Patch(ctx, rss, base); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	// Retried on the poll interval, not with error backoff.
	return nil
}

// explainAPIError adds what to do about the Forgejo errors people hit first.
func explainAPIError(err error) error {
	var apiErr *forgejo.APIError
	if !errors.As(err, &apiErr) {
		return err
	}
	switch apiErr.StatusCode {
	case http.StatusUnauthorized:
		return fmt.Errorf("%w (the token is invalid or expired)", err)
	case http.StatusForbidden:
		return fmt.Errorf("%w (Forgejo only lets the owner of the scope manage its runners: "+
			"use a token of the repository or organization owner, or of a site administrator for Instance scope)", err)
	}
	return err
}

func (r *RunnerScaleSetReconciler) forgejoClient(
	ctx context.Context, namespace string, cfg actionsv1alpha1.ForgejoConfig,
) (*forgejo.Client, error) {
	factory := r.NewForgejoClient
	if factory == nil {
		factory = NewForgejoClient
	}
	return factory(ctx, r.Client, namespace, cfg)
}

// forget drops what is kept in memory about a deleted scale set, and the
// registration that kept its labels online.
func (r *RunnerScaleSetReconciler) forget(ctx context.Context, key types.NamespacedName) ctrl.Result {
	r.jobs.forget(key)
	r.runs.forget(key)
	r.slots.forget(key)
	forgetScaleSetMetrics(key)
	if err := r.presence.forget(ctx, key); err != nil {
		logf.FromContext(ctx).Info("the deleted scale set's online entry is still in Forgejo, will retry", "cause", err.Error())
		return ctrl.Result{RequeueAfter: time.Minute}
	}
	return ctrl.Result{}
}

func (r *RunnerScaleSetReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// clampInt32 converts a count for status, saturating instead of overflowing.
func clampInt32(n int) int32 {
	if n > math.MaxInt32 {
		return math.MaxInt32
	}
	if n < 0 {
		return 0
	}
	return int32(n)
}

// SetupWithManager sets up the controller with the Manager.
func (r *RunnerScaleSetReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		// Only spec changes (and deletion, which bumps the generation): the
		// status written after every poll must not trigger another poll.
		For(&actionsv1alpha1.RunnerScaleSet{},
			builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Owns(&actionsv1alpha1.EphemeralRunner{}).
		Named("runnerscaleset").
		WithOptions(concurrently).
		Complete(r)
}
