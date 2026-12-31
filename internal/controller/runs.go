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
	// runReadTimeout limits how long reading runs may delay the scaling.
	runReadTimeout = 5 * time.Second
	// runReadPause is how long nothing is read after a failure.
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
	// pausedUntil is set after a failure.
	pausedUntil time.Time
}

type runInfo struct {
	repository string
	// run is nil until it was read.
	run     *forgejo.Run
	blocked []forgejo.Job
	// blockedRead is when blocked was read.
	blockedRead time.Time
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

// readRuns reads the runs of source that were not read yet. See read for the
// result.
func (t *runTracker) readRuns(ctx context.Context, fc *forgejo.Client, source string, now time.Time) *metav1.Condition {
	return t.read(ctx, source, now,
		func(info *runInfo) bool { return info.run == nil },
		func(ctx context.Context, repository string, id int64) (func(*runInfo), error) {
			run, err := fc.GetRun(ctx, repository, id)
			return func(info *runInfo) { info.run = run }, err
		})
}

// readBlocked reads the blocked jobs of the runs of source: once, and again
// for as long as a run has some. See read for the result.
func (t *runTracker) readBlocked(
	ctx context.Context, fc *forgejo.Client, source string, now time.Time,
) *metav1.Condition {
	return t.read(ctx, source, now,
		func(info *runInfo) bool {
			return info.blockedRead.IsZero() || len(info.blocked) > 0 && now.Sub(info.blockedRead) >= blockedRefresh
		},
		func(ctx context.Context, repository string, id int64) (func(*runInfo), error) {
			jobs, err := fc.ListRunJobs(ctx, repository, id)
			jobs = slices.DeleteFunc(jobs, func(j forgejo.Job) bool { return j.Status != forgejo.JobStatusBlocked })
			return func(info *runInfo) { info.blocked, info.blockedRead = jobs, now }, err
		})
}

// read calls get for the runs of source that are due, the oldest runsPerPoll of
// them, and applies what it returns. Requests go out without the lock. The
// result is the RunDetails condition to set, or nil when nothing was read.
func (t *runTracker) read(
	ctx context.Context, source string, now time.Time, due func(*runInfo) bool,
	get func(ctx context.Context, repository string, id int64) (apply func(*runInfo), err error),
) *metav1.Condition {
	t.mu.Lock()
	repositories := map[runKey]string{}
	if s := t.sources[source]; s != nil && !now.Before(s.pausedUntil) {
		for id, info := range s.runs {
			if due(info) {
				repositories[id] = info.repository
			}
		}
	}
	t.mu.Unlock()
	if len(repositories) == 0 {
		return nil
	}
	ids := slices.SortedFunc(maps.Keys(repositories), func(a, b runKey) int { return cmp.Compare(a.run, b.run) })
	ctx, cancel := context.WithTimeout(ctx, runReadTimeout)
	defer cancel()
	for _, id := range ids[:min(len(ids), runsPerPoll)] {
		apply, err := get(ctx, repositories[id], id.run)
		if forgejo.IsNotFound(err) {
			// Deleted, or in a repository the token can't see. Asking again
			// would not help.
			apply, err = func(info *runInfo) {
				info.run, info.blocked, info.blockedRead = &forgejo.Run{}, nil, now
			}, nil
		}
		t.mu.Lock()
		if s := t.sources[source]; s != nil {
			if err != nil {
				s.pausedUntil = now.Add(runReadPause)
			} else if info := s.runs[id]; info != nil {
				apply(info)
			}
		}
		t.mu.Unlock()
		if err != nil {
			return runDetailsFailed(err)
		}
	}
	return &metav1.Condition{
		Type: ConditionRunDetails, Status: metav1.ConditionTrue, Reason: "Available",
		Message: "Forgejo answers questions about workflow runs",
	}
}

func runDetailsFailed(err error) *metav1.Condition {
	c := &metav1.Condition{
		Type: ConditionRunDetails, Status: metav1.ConditionFalse, Reason: "ReadFailed", Message: err.Error(),
	}
	if forgejo.IsForbidden(err) {
		c.Reason = "Forbidden"
		c.Message = "the token lacks the permission read:repository: priorities by workflow, event or ref " +
			"match nothing, and jobs that need other jobs are missing in queue"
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
