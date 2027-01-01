package controller

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"

	actionsv1alpha1 "github.com/duchaineo1/forgejo-runner-operator/api/v1alpha1"
	"github.com/duchaineo1/forgejo-runner-operator/internal/forgejo"
)

// failedRunnerRetention is how long Failed EphemeralRunners stay around to be
// inspected before the scale set deletes them.
const failedRunnerRetention = time.Hour

// failedRunnerRetryDelay replaces failedRunnerRetention while the runner's job
// still waits: the job gets no new runner until the failed one is deleted. It is
// also how long after the start of a failed idle runner the next one may start.
const failedRunnerRetryDelay = time.Minute

// heldAfter is how long a runner must have been online without its job for the
// job to count as held back by Forgejo. Runners ask for it every 2 seconds.
const heldAfter = 10 * time.Second

// idleHeadStart is how long a waiting job is left to an idle runner, which asks
// for jobs every 2 seconds, before it gets a runner of its own.
const idleHeadStart = 5 * time.Second

// heldRetryDelay is how long after the last runner of a held job was given up a
// scale set without a slot to spare tries a held job again. It counts for the
// set, not the job: many held jobs must not take the slots of all others.
const heldRetryDelay = time.Minute

// lowPriorityTurn is how often a job may start before others of a higher
// priority, and how long it must have waited for that. Without it, jobs of a low
// priority could wait forever.
const lowPriorityTurn = 10 * time.Minute

// labelNames returns the names of forgejo-runner labels ("name:scheme://…").
func labelNames(labels []string) []string {
	names := make([]string, 0, len(labels))
	for _, l := range labels {
		name, _, _ := strings.Cut(l, ":")
		if name != "" && !slices.Contains(names, name) {
			names = append(names, name)
		}
	}
	return names
}

// servable reports whether every runs-on label of job is one of names.
func servable(job forgejo.Job, names []string) bool {
	if len(job.RunsOn) == 0 {
		return false
	}
	for _, l := range job.RunsOn {
		if !slices.Contains(names, l) {
			return false
		}
	}
	return true
}

// boundRunnerName names the runner for one job attempt.
func boundRunnerName(scaleSet, handle string) string {
	sum := sha256.Sum256([]byte(handle))
	return scaleSet + "-" + hex.EncodeToString(sum[:])[:10]
}

// idleRunnerNames returns n free idle-slot names ("<set>-idle-<i>"), skipping
// slots any existing runner (even one being deleted) still holds.
func idleRunnerNames(scaleSet string, runners []*actionsv1alpha1.EphemeralRunner, n int) []string {
	taken := map[string]bool{}
	for _, er := range runners {
		taken[er.Name] = true
	}
	var names []string
	for i := 0; len(names) < n; i++ {
		name := fmt.Sprintf("%s-idle-%d", scaleSet, i)
		if !taken[name] {
			names = append(names, name)
		}
	}
	return names
}

// templateHash identifies the runner settings an EphemeralRunner was built from.
func templateHash(t *actionsv1alpha1.RunnerTemplate, cache *actionsv1alpha1.RunnerCacheRef) string {
	b, _ := json.Marshal(t)
	if cache != nil {
		// Only when set, so turning the cache on doesn't change the hash
		// of sets without one.
		c, _ := json.Marshal(cache)
		b = append(b, c...)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])[:10]
}

func finished(er *actionsv1alpha1.EphemeralRunner) bool {
	return er.Status.Phase == actionsv1alpha1.EphemeralRunnerSucceeded ||
		er.Status.Phase == actionsv1alpha1.EphemeralRunnerFailed
}

// online reports whether Forgejo has seen the runner ask for a job. Its phase is
// Registered even before it has a pod.
func online(er *actionsv1alpha1.EphemeralRunner) bool {
	return meta.IsStatusConditionTrue(er.Status.Conditions, ConditionWaitingForJob)
}

// readiness orders idle runners by how close they are to taking a job.
func readiness(er *actionsv1alpha1.EphemeralRunner) int {
	switch {
	case online(er):
		return 2
	case er.Status.Phase == actionsv1alpha1.EphemeralRunnerRegistered:
		return 1
	}
	return 0
}

// newestFailedIdle returns the failed idle runner created last, or nil.
func newestFailedIdle(runners []*actionsv1alpha1.EphemeralRunner) *actionsv1alpha1.EphemeralRunner {
	var newest *actionsv1alpha1.EphemeralRunner
	for _, er := range runners {
		if er.Spec.JobHandle == "" && er.Status.Phase == actionsv1alpha1.EphemeralRunnerFailed &&
			(newest == nil || newest.CreationTimestamp.Before(&er.CreationTimestamp) ||
				newest.CreationTimestamp.Equal(&er.CreationTimestamp) && newest.Name < er.Name) {
			newest = er
		}
	}
	return newest
}

// spareIdle returns how many idle runners are ready and have no job yet. Their
// phase shows late that they have one. Forgejo's list shows it at once: as a
// running job that no runner here is bound to. runningIdle of those jobs belong
// to runners that already left the idle ones.
func spareIdle(
	idle []*actionsv1alpha1.EphemeralRunner, runningIdle int, jobs []forgejo.Job, bound map[string]bool,
) int {
	ready := 0
	for _, er := range idle {
		if online(er) {
			ready++
		}
	}
	taken := -runningIdle
	for _, j := range jobs {
		if j.Status == forgejo.JobStatusRunning && !bound[j.Handle] {
			taken++
		}
	}
	return ready - max(taken, 0)
}

// leaveToIdle takes out of jobs, oldest first, the ones spare idle runners are
// about to take. A runner bound to such a job would lose it and only cost a pod.
func leaveToIdle(jobs []forgejo.Job, times map[string]jobTimes, spare int, now time.Time) []forgejo.Job {
	var left []forgejo.Job
	for _, j := range jobs {
		if t := times[j.Handle]; spare > 0 && t.held.IsZero() && now.Sub(t.firstSeen) < idleHeadStart {
			spare--
			continue
		}
		left = append(left, j)
	}
	return left
}

// keepFinished reports whether a finished runner stays to be inspected. Of the
// failed idle ones only failedIdle, the newest, does: they have no job that
// would limit how many there can be. A runner whose job is to be started again
// stays until that is done.
func keepFinished(
	er *actionsv1alpha1.EphemeralRunner, jobWaits bool, failedIdle *actionsv1alpha1.EphemeralRunner, now time.Time,
) bool {
	retention := failedRunnerRetention
	if jobWaits {
		retention = failedRunnerRetryDelay
	}
	return rerunPending(er) || er.Status.Phase == actionsv1alpha1.EphemeralRunnerFailed &&
		now.Sub(er.CreationTimestamp.Time) < retention &&
		(er.Spec.JobHandle != "" || er == failedIdle)
}

// heldBack reports whether Forgejo keeps a bound runner's job from it, as it
// does with a job whose concurrency group is busy.
func heldBack(er *actionsv1alpha1.EphemeralRunner, now time.Time) bool {
	c := meta.FindStatusCondition(er.Status.Conditions, ConditionWaitingForJob)
	return c != nil && now.Sub(c.LastTransitionTime.Time) >= heldAfter
}

// takeFair takes up to n jobs and counts them in repoRunners. Each time it is
// a job of the highest priority, of these one of a repository with the fewest
// runners, and there the oldest. jobs must be sorted oldest first.
func takeFair(
	jobs []forgejo.Job, times map[string]jobTimes, n int, repoRunners map[int64]int,
) (taken, left []forgejo.Job) {
	left = slices.Clone(jobs)
	for len(taken) < n && len(left) > 0 {
		next := 0
		for i, j := range left {
			if cmp.Or(
				cmp.Compare(times[left[next].Handle].priority, times[j.Handle].priority),
				cmp.Compare(repoRunners[j.RepoID], repoRunners[left[next].RepoID]),
			) < 0 {
				next = i
			}
		}
		repoRunners[left[next].RepoID]++
		taken = append(taken, left[next])
		left = slices.Delete(left, next, next+1)
	}
	return taken, left
}

// oldestPassedOver returns the index of the oldest job that others of a higher
// priority go ahead of, and that has waited for lowPriorityTurn, or -1. jobs
// must be sorted oldest first.
func oldestPassedOver(jobs []forgejo.Job, times map[string]jobTimes, now time.Time) int {
	top := int32(math.MinInt32)
	for _, j := range jobs {
		top = max(top, times[j.Handle].priority)
	}
	return slices.IndexFunc(jobs, func(j forgejo.Job) bool {
		t := times[j.Handle]
		return t.priority < top && now.Sub(t.firstSeen) >= lowPriorityTurn
	})
}

// jobPick is which jobs get the free slots.
type jobPick struct {
	picked []forgejo.Job
	// next are the jobs that would get the slots after these, first to last.
	// Behind the first maxQueueShown it may leave some out.
	next []forgejo.Job
	// short is how many slots more it needs from runners of held jobs.
	short int
	// turn says one of picked is there although others have a higher priority.
	turn bool
}

// pickJobs chooses which jobs get the free slots. mayRetry says a job that was
// held before may be tried although others need the slots, turnDue that one of
// a lower priority may go first.
func pickJobs(
	jobs []forgejo.Job, times map[string]jobTimes, free int, repoRunners map[int64]int,
	mayRetry, turnDue bool, now time.Time,
) (p jobPick) {
	var ready, wasHeld []forgejo.Job
	for _, j := range jobs {
		if times[j.Handle].held.IsZero() {
			ready = append(ready, j)
		} else {
			wasHeld = append(wasHeld, j)
		}
	}
	// The one tried longest ago goes first.
	slices.SortStableFunc(wasHeld, func(a, b forgejo.Job) int {
		return times[a.Handle].held.Compare(times[b.Handle].held)
	})
	if len(wasHeld) > 0 && free <= len(ready) && mayRetry {
		// Without this no held job would get a slot, and one that Forgejo
		// has released would wait for as long as the others need them all.
		if free == 0 {
			p.short = 1
		} else {
			p.picked = append(p.picked, wasHeld[0])
			repoRunners[wasHeld[0].RepoID]++
			wasHeld = wasHeld[1:]
			free--
		}
	}
	if turnDue && free > 0 && free < len(ready) {
		if i := oldestPassedOver(ready, times, now); i >= 0 {
			p.turn = true
			p.picked = append(p.picked, ready[i])
			repoRunners[ready[i].RepoID]++
			ready = slices.Delete(ready, i, i+1)
			free--
		}
	}
	taken, left := takeFair(ready, times, free, repoRunners)
	p.picked = append(p.picked, taken...)
	free = min(free-len(taken), len(wasHeld))
	p.picked = append(p.picked, wasHeld[:free]...)
	p.short = max(p.short, len(left))

	p.next, _ = takeFair(left, times, maxQueueShown, maps.Clone(repoRunners))
	p.next = append(p.next, wasHeld[free:]...)
	return p
}

// scalePlan is what one reconcile of a RunnerScaleSet should change.
type scalePlan struct {
	// BindJobs are waiting jobs that get a new runner bound to their handle.
	BindJobs []forgejo.Job
	// LeftToIdle is how many jobs idle runners get the chance to take first.
	LeftToIdle int
	// NewIdle is how many handle-less runners to add for minRunners.
	NewIdle int
	// Delete are finished runners to remove now.
	Delete []*actionsv1alpha1.EphemeralRunner
	// Retire are idle runners the set no longer wants: built from an outdated
	// template, or more than minRunners. One may have taken a job that its
	// phase doesn't show yet; the caller asks Forgejo before deleting.
	Retire []*actionsv1alpha1.EphemeralRunner
	// CheckBound are bound runners whose job is no longer waiting and that
	// have not reported running it. They may have lost their job to another
	// runner, or it was cancelled; the caller asks Forgejo before deleting.
	CheckBound []*actionsv1alpha1.EphemeralRunner

	// Release are bound runners to remove because Forgejo holds their job
	// back while other jobs need the slot.
	Release []*actionsv1alpha1.EphemeralRunner

	// Turn says one of BindJobs is there although others have a higher priority.
	Turn bool

	// Queue are the first jobs without a running runner, and Reasons counts why
	// each of them all has none.
	Queue   []actionsv1alpha1.QueuedJob
	Reasons map[string]int

	// For status.
	Waiting, Current, Idle, Running int
}

// nextPoll is poll, or sooner when idle runners were left jobs they may not take.
func (p scalePlan) nextPoll(poll time.Duration) time.Duration {
	if p.LeftToIdle > 0 {
		return min(poll, idleHeadStart)
	}
	return poll
}

// planScale decides how a scale set moves towards its waiting jobs. jobs must
// already be filtered to the ones the set can serve. times is what is known
// about them, by handle.
//
// Forgejo doesn't tell which waiting jobs it holds back, so a runner finds out
// by asking for its job. Held jobs may use slots nobody else needs, and start at
// once when released. While other jobs wait, their runners go, and the held jobs
// are tried again one at a time. lastTurn is when a plan last had a Turn.
//
// grant is asked how many runners the set may have, given how many it has and
// wants. nil stands for maxRunners.
func planScale(
	jobs []forgejo.Job, runners []*actionsv1alpha1.EphemeralRunner, times map[string]jobTimes,
	minRunners, maxRunners int, grant func(runners, want int) int, hash string, lastTurn, now time.Time,
) scalePlan {
	var p scalePlan

	waiting := map[string]bool{}
	repoOf := map[string]int64{}
	var waitingJobs []forgejo.Job
	for _, j := range jobs {
		repoOf[j.Handle] = j.RepoID
		if j.Status == forgejo.JobStatusWaiting && j.Handle != "" && !waiting[j.Handle] {
			waiting[j.Handle] = true
			waitingJobs = append(waitingJobs, j)
		}
	}
	p.Waiting = len(waitingJobs)
	// Oldest job first, so a capped set works through each repository's queue
	// in order.
	slices.SortFunc(waitingJobs, func(a, b forgejo.Job) int { return cmp.Compare(a.ID, b.ID) })

	bound := map[string]bool{}
	active, runningIdle := 0, 0
	var idle []*actionsv1alpha1.EphemeralRunner
	failedIdle := newestFailedIdle(runners)
	repoRunners := map[int64]int{}
	var held []*actionsv1alpha1.EphemeralRunner
	retrying := false // a runner is trying a job that was held before
	for _, er := range runners {
		// Runner names come from the job handle, so even a finished runner
		// keeps its job from getting another one until it is deleted.
		if er.Spec.JobHandle != "" {
			bound[er.Spec.JobHandle] = true
		}
		if !er.DeletionTimestamp.IsZero() {
			continue
		}
		if finished(er) {
			if !keepFinished(er, waiting[er.Spec.JobHandle], failedIdle, now) {
				p.Delete = append(p.Delete, er)
			}
			continue
		}
		running := er.Status.Phase == actionsv1alpha1.EphemeralRunnerRunning
		switch {
		case running:
			p.Running++
			if er.Spec.JobHandle == "" {
				runningIdle++
			}
		case er.Spec.JobHandle == "" && er.Spec.TemplateHash != hash:
			p.Retire = append(p.Retire, er)
		case er.Spec.JobHandle == "":
			idle = append(idle, er)
		case !waiting[er.Spec.JobHandle]:
			p.CheckBound = append(p.CheckBound, er)
		case heldBack(er, now):
			held = append(held, er)
			active++
			continue
		case !times[er.Spec.JobHandle].held.IsZero():
			retrying = true
		}
		if repo, ok := repoOf[er.Spec.JobHandle]; ok {
			repoRunners[repo]++
		}
		active++
	}
	p.Idle = len(idle)
	p.Current = active

	var unbound []forgejo.Job
	// Of all jobs: the last one tried is still bound while its runner is being
	// deleted.
	var lastTry time.Time
	for _, j := range waitingJobs {
		if held := times[j.Handle].held; held.After(lastTry) {
			lastTry = held
		}
		if !bound[j.Handle] {
			unbound = append(unbound, j)
		}
	}
	waitingUnbound := len(unbound)
	// Those above minRunners are about to go.
	unbound = leaveToIdle(unbound, times, min(spareIdle(idle, runningIdle, jobs, bound), minRunners), now)
	p.LeftToIdle = waitingUnbound - len(unbound)

	limit, full := maxRunners, fmt.Sprintf("the scale set has all of its runners (maxRunners: %d)", maxRunners)
	if grant != nil {
		// Only jobs borrow slots, idle runners don't.
		withIdle := active + len(unbound) + max(minRunners-len(idle), 0)
		limit = grant(active, max(active+len(unbound), min(withIdle, maxRunners)))
		full = "the scale sets that share slots have no free one"
	}
	free, over := max(limit-active, 0), max(active-limit, 0)
	mayRetry := !retrying && now.Sub(lastTry) >= heldRetryDelay
	pick := pickJobs(unbound, times, free, repoRunners, mayRetry, now.Sub(lastTurn) >= lowPriorityTurn, now)
	p.BindJobs, p.Turn = pick.picked, pick.turn
	free -= len(p.BindJobs)
	// The newest jobs give way first: Forgejo releases the oldest one next.
	slices.SortFunc(held, func(a, b *actionsv1alpha1.EphemeralRunner) int {
		return cmp.Compare(b.Spec.JobID, a.Spec.JobID)
	})
	p.Release = held[:min(pick.short+over, len(held))]
	// What others need back and no held job gives, idle runners do.
	keepIdle := minRunners
	if over -= len(p.Release); over > 0 {
		keepIdle = min(keepIdle, max(len(idle)-over, 0))
	}
	p.explainQueue(waitingJobs, unbound, pick.next, runners, idle, times, full, now)
	need := keepIdle - len(idle)
	switch {
	case need < 0:
		// The same ones every time, and those that are ready stay.
		slices.SortFunc(idle, func(a, b *actionsv1alpha1.EphemeralRunner) int {
			if a, b := readiness(a), readiness(b); a != b {
				return cmp.Compare(b, a)
			}
			return cmp.Compare(a.Name, b.Name)
		})
		p.Retire = append(p.Retire, idle[keepIdle:]...)
	case failedIdle == nil || now.Sub(failedIdle.CreationTimestamp.Time) >= failedRunnerRetryDelay:
		p.NewIdle = min(need, free)
	}
	return p
}
