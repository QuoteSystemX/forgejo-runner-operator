package controller

import (
	"cmp"
	"context"
	"encoding/json"
	"maps"
	"slices"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	actionsv1alpha1 "github.com/duchaineo1/forgejo-runner-operator/api/v1alpha1"
	"github.com/duchaineo1/forgejo-runner-operator/internal/forgejo"
)

// ConditionRunDetails is False when Forgejo doesn't tell about workflow runs,
// with what to do about it.
const ConditionRunDetails = "RunDetails"

const (
	// blockedRefresh is how often the blocked jobs of a run are read again.
	blockedRefresh = 30 * time.Second
	// runsPerPoll limits how many runs are read in one poll. The rest follow
	// in the next ones.
	runsPerPoll = 10
	// runReadTimeout limits how long reading runs may delay the scaling, and
	// reading a job the end of its runner.
	runReadTimeout = 5 * time.Second
	// runReadPause is how long a run is left alone after a failure.
	runReadPause = time.Minute
)

// runTracker knows of active runs what the list of jobs doesn't tell: what
// started them, and which jobs wait for others. Forgejo lists only waiting and
// running jobs, so scale sets with the same access share what one of them sees:
// a job may need one that runs in another set.
type runTracker struct {
	mu      sync.Mutex
	sources map[string]*runSource
}

// runSource is one Forgejo, seen with one token at one scope.
type runSource struct {
	runs map[runKey]*runInfo
	// works says that a run could be read once. Until then a failure pauses
	// the source, not just the run.
	works       bool
	pausedUntil time.Time
}

type runInfo struct {
	repository string
	// run is nil until it was read.
	run     *forgejo.Run
	blocked []forgejo.Job
	// blockedRead is when blocked was read.
	blockedRead time.Time
	// problem is why the last read failed, or nil. pausedUntil is set with it.
	problem     error
	pausedUntil time.Time
	// seenBy are the scale sets that have jobs of the run in their list.
	seenBy map[types.NamespacedName]bool
}

// runSourceKey tells apart what may see different runs.
func runSourceKey(rss *actionsv1alpha1.RunnerScaleSet) string {
	b, _ := json.Marshal(rss.Spec.Forgejo)
	return rss.Namespace + string(b)
}

// repositoryOf returns the job's repository as "owner/name", or "" if unknown.
func repositoryOf(job forgejo.Job, scope forgejo.Scope) string {
	if scope.Kind == forgejo.ScopeRepository {
		return scope.Owner + "/" + scope.Repository
	}
	return job.Repository()
}

// see records the runs of jobs, which are all active jobs of the scale set key,
// and forgets the runs that no scale set has jobs of any more.
func (t *runTracker) see(
	key types.NamespacedName, source string, scope forgejo.Scope, jobs []forgejo.Job,
) {
	t.mu.Lock()
	defer t.mu.Unlock()
	active := map[runKey]string{}
	for _, j := range jobs {
		if repository := repositoryOf(j, scope); repository != "" && j.RunID != 0 {
			active[runKey{j.RepoID, j.RunID}] = repository
		}
	}
	if t.sources == nil {
		t.sources = map[string]*runSource{}
	}
	if t.sources[source] == nil {
		t.sources[source] = &runSource{runs: map[runKey]*runInfo{}}
	}
	runs := t.sources[source].runs
	for id, repository := range active {
		if runs[id] == nil {
			runs[id] = &runInfo{repository: repository, seenBy: map[types.NamespacedName]bool{}}
		}
		runs[id].seenBy[key] = true
	}
	t.leave(key, func(s *runSource, id runKey) bool { return s != t.sources[source] || active[id] == "" })
}

// leave removes key from the runs that gone says it has no jobs of. t.mu must
// be held.
func (t *runTracker) leave(key types.NamespacedName, gone func(*runSource, runKey) bool) {
	for name, s := range t.sources {
		for id, info := range s.runs {
			if gone(s, id) {
				delete(info.seenBy, key)
			}
			if len(info.seenBy) == 0 {
				delete(s.runs, id)
			}
		}
		if len(s.runs) == 0 {
			delete(t.sources, name)
		}
	}
}

func (t *runTracker) forget(key types.NamespacedName) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.leave(key, func(*runSource, runKey) bool { return true })
}

// readRuns reads the runs of source that were not read yet.
func (t *runTracker) readRuns(ctx context.Context, fc *forgejo.Client, source string, now time.Time) {
	t.read(ctx, source, now,
		func(info *runInfo) bool { return info.run == nil },
		func(ctx context.Context, repository string, id int64) (func(*runInfo), error) {
			run, err := fc.GetRun(ctx, repository, id)
			return func(info *runInfo) { info.run = run }, err
		})
}

// readBlocked reads the blocked jobs of the runs of source: once, and again
// for as long as a run has some.
func (t *runTracker) readBlocked(ctx context.Context, fc *forgejo.Client, source string, now time.Time) {
	t.read(ctx, source, now,
		func(info *runInfo) bool {
			return info.blockedRead.IsZero() || len(info.blocked) > 0 && now.Sub(info.blockedRead) >= blockedRefresh
		},
		func(ctx context.Context, repository string, id int64) (func(*runInfo), error) {
			jobs, err := fc.ListRunJobs(ctx, repository, id)
			jobs = slices.DeleteFunc(jobs, func(j forgejo.Job) bool { return j.Status != forgejo.JobStatusBlocked })
			return func(info *runInfo) { info.blocked, info.blockedRead = jobs, now }, err
		})
}

// read calls get for up to runsPerPoll runs of source that are due, and applies
// what it returns. A run that fails is left alone for runReadPause, and all of
// them are while none has ever worked: then it is the token. Requests go out
// without the lock.
func (t *runTracker) read(
	ctx context.Context, source string, now time.Time, due func(*runInfo) bool,
	get func(ctx context.Context, repository string, id int64) (apply func(*runInfo), err error),
) {
	t.mu.Lock()
	s := t.sources[source]
	runs := map[runKey]runInfo{}
	if s != nil && !now.Before(s.pausedUntil) {
		for id, info := range s.runs {
			if due(info) && !now.Before(info.pausedUntil) {
				runs[id] = *info
			}
		}
	}
	t.mu.Unlock()
	// Those never read first, then those read longest ago; what failed before
	// goes after what was not tried.
	ids := slices.SortedFunc(maps.Keys(runs), func(a, b runKey) int {
		return cmp.Or(runs[a].blockedRead.Compare(runs[b].blockedRead),
			runs[a].pausedUntil.Compare(runs[b].pausedUntil), cmp.Compare(a.run, b.run))
	})
	ctx, cancel := context.WithTimeout(ctx, runReadTimeout)
	defer cancel()
	for i, id := range ids[:min(len(ids), runsPerPoll)] {
		apply, err := get(ctx, runs[id].repository, id.run)
		if i > 0 && ctx.Err() != nil {
			// The others used up the time. It comes first in the next poll.
			return
		}
		t.mu.Lock()
		if err == nil {
			s.works = true
		} else if !s.works {
			s.pausedUntil = now.Add(runReadPause)
		}
		// It may be gone by now.
		if info := s.runs[id]; info != nil {
			info.problem = err
			if err == nil {
				apply(info)
			} else {
				info.blocked, info.blockedRead, info.pausedUntil = nil, time.Time{}, now.Add(runReadPause)
			}
		}
		stop := !s.works || ctx.Err() != nil
		t.mu.Unlock()
		if stop {
			return
		}
	}
}

// condition returns the RunDetails condition for source, or nil when nothing
// was read of the runs that are active now.
func (t *runTracker) condition(source string) *metav1.Condition {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.sources[source]
	if s == nil {
		return nil
	}
	var c *metav1.Condition
	for _, id := range slices.SortedFunc(maps.Keys(s.runs), func(a, b runKey) int { return cmp.Compare(a.run, b.run) }) {
		info := s.runs[id]
		if info.problem != nil {
			return runDetailsFailed(info.repository, info.problem)
		}
		if info.run != nil || !info.blockedRead.IsZero() {
			c = &metav1.Condition{
				Type: ConditionRunDetails, Status: metav1.ConditionTrue, Reason: "Available",
				Message: "Forgejo answers questions about workflow runs",
			}
		}
	}
	return c
}

func runDetailsFailed(repository string, err error) *metav1.Condition {
	c := &metav1.Condition{
		Type: ConditionRunDetails, Status: metav1.ConditionFalse, Reason: "ReadFailed",
		Message: "reading a workflow run of " + repository + ": " + err.Error(),
	}
	switch {
	case forgejo.IsForbidden(err):
		c.Reason = "Forbidden"
		c.Message += " (the token needs the permission read:repository)"
	case forgejo.IsNotFound(err):
		c.Reason = "NotFound"
		c.Message += " (the token's owner has to see the repository)"
	}
	return c
}

// run returns what is known about a run of source.
func (t *runTracker) run(source string, id runKey) forgejo.Run {
	t.mu.Lock()
	defer t.mu.Unlock()
	if s := t.sources[source]; s != nil && s.runs[id] != nil && s.runs[id].run != nil {
		return *s.runs[id].run
	}
	return forgejo.Run{}
}

// blocked returns the blocked jobs of the runs of source, oldest first, and
// their repositories by job ID.
func (t *runTracker) blocked(source string) (jobs []forgejo.Job, repositories map[int64]string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	repositories = map[int64]string{}
	if s := t.sources[source]; s != nil {
		for _, info := range s.runs {
			for _, j := range info.blocked {
				jobs = append(jobs, j)
				repositories[j.ID] = info.repository
			}
		}
	}
	slices.SortFunc(jobs, func(a, b forgejo.Job) int { return cmp.Compare(a.ID, b.ID) })
	return jobs, repositories
}
