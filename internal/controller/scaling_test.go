package controller

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	actionsv1alpha1 "github.com/duchaineo1/forgejo-runner-operator/api/v1alpha1"
	"github.com/duchaineo1/forgejo-runner-operator/internal/forgejo"
)

var planNow = time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)

func waitingJob(id int64, handle string) forgejo.Job {
	return forgejo.Job{ID: id, Handle: handle, Status: forgejo.JobStatusWaiting, RunsOn: []string{"docker"}}
}

func runnerFor(name, handle, hash string, phase actionsv1alpha1.EphemeralRunnerPhase, age time.Duration) *actionsv1alpha1.EphemeralRunner {
	return &actionsv1alpha1.EphemeralRunner{
		ObjectMeta: metav1.ObjectMeta{Name: name, CreationTimestamp: metav1.Time{Time: planNow.Add(-age)}},
		Spec:       actionsv1alpha1.EphemeralRunnerSpec{JobHandle: handle, TemplateHash: hash},
		Status:     actionsv1alpha1.EphemeralRunnerStatus{Phase: phase},
	}
}

func handles(jobs []forgejo.Job) []string {
	var out []string
	for _, j := range jobs {
		out = append(out, j.Handle)
	}
	return out
}

func names(ers []*actionsv1alpha1.EphemeralRunner) []string {
	var out []string
	for _, er := range ers {
		out = append(out, er.Name)
	}
	return out
}

func TestPlanScaleBindsWaitingJobsOldestFirstUpToMax(t *testing.T) {
	jobs := []forgejo.Job{waitingJob(3, "c"), waitingJob(1, "a"), waitingJob(2, "b"), waitingJob(4, "d")}
	runners := []*actionsv1alpha1.EphemeralRunner{
		runnerFor("r-a", "a", "h", actionsv1alpha1.EphemeralRunnerRegistered, time.Second),
	}
	p := planScale(jobs, runners, nil, 0, 3, nil, "h", time.Time{}, planNow)

	if got := handles(p.BindJobs); !slices.Equal(got, []string{"b", "c"}) {
		t.Errorf("BindJobs = %v, want [b c] (a is bound, max 3)", got)
	}
	if p.Waiting != 4 || p.Current != 1 {
		t.Errorf("Waiting=%d Current=%d", p.Waiting, p.Current)
	}
}

func TestPlanScaleIgnoresRunningJobsAndDuplicates(t *testing.T) {
	running := waitingJob(5, "e")
	running.Status = forgejo.JobStatusRunning
	jobs := []forgejo.Job{waitingJob(1, "a"), waitingJob(1, "a"), running}
	p := planScale(jobs, nil, nil, 0, 10, nil, "h", time.Time{}, planNow)
	if got := handles(p.BindJobs); !slices.Equal(got, []string{"a"}) {
		t.Errorf("BindJobs = %v", got)
	}
}

func onlineIdle(name, hash string, phase actionsv1alpha1.EphemeralRunnerPhase) *actionsv1alpha1.EphemeralRunner {
	er := runnerFor(name, "", hash, phase, time.Minute)
	meta.SetStatusCondition(&er.Status.Conditions, metav1.Condition{Type: ConditionWaitingForJob, Status: metav1.ConditionTrue})
	return er
}

func TestPlanScaleLeavesNewJobsToIdleRunners(t *testing.T) {
	const registered, running = actionsv1alpha1.EphemeralRunnerRegistered, actionsv1alpha1.EphemeralRunnerRunning
	idle := onlineIdle("idle-0", "h", registered)
	starting := runnerFor("idle-1", "", "h", registered, time.Second)
	busyIdle := onlineIdle("idle-2", "h", running)
	outdated := onlineIdle("idle-3", "old", registered)
	busyBound := runnerFor("r-own", "own", "h", running, time.Minute)
	runs := func(id int64, handle string) forgejo.Job {
		j := waitingJob(id, handle)
		j.Status = forgejo.JobStatusRunning
		return j
	}
	fresh := jobTimes{firstSeen: planNow.Add(-4 * time.Second)}

	for name, tc := range map[string]struct {
		minRunners int
		running    []forgejo.Job
		runners    []*actionsv1alpha1.EphemeralRunner
		timesOfA   jobTimes
		want       []string // of the waiting jobs a and b
	}{
		"the oldest job is left to the idle runner": {1, nil, []*actionsv1alpha1.EphemeralRunner{idle}, fresh, []string{"b"}},
		"a starting runner takes no job yet":        {1, nil, []*actionsv1alpha1.EphemeralRunner{starting}, fresh, []string{"a", "b"}},
		"an outdated runner is about to go":         {1, nil, []*actionsv1alpha1.EphemeralRunner{outdated}, fresh, []string{"a", "b"}},
		"a runner above minRunners is about to go":  {0, nil, []*actionsv1alpha1.EphemeralRunner{idle}, fresh, []string{"a", "b"}},
		"the idle runner has a job, its phase lags": {
			1, []forgejo.Job{runs(1, "taken")}, []*actionsv1alpha1.EphemeralRunner{idle}, fresh, []string{"a", "b"},
		},
		"the running job is another idle runner's": {
			1, []forgejo.Job{runs(1, "taken")}, []*actionsv1alpha1.EphemeralRunner{idle, busyIdle}, fresh, []string{"b"},
		},
		"a runner whose job is over is not a spare one": {
			1, nil, []*actionsv1alpha1.EphemeralRunner{busyIdle}, fresh, []string{"a", "b"},
		},
		"the running job is a bound runner's": {
			1, []forgejo.Job{runs(1, "own")}, []*actionsv1alpha1.EphemeralRunner{idle, busyBound}, fresh, []string{"b"},
		},
		"a bound runner's job doesn't hide a taken one": {
			1, []forgejo.Job{runs(1, "own"), runs(5, "taken")}, []*actionsv1alpha1.EphemeralRunner{idle, busyBound},
			fresh, []string{"a", "b"},
		},
		"the idle runner did not take the job in time": {
			1, nil, []*actionsv1alpha1.EphemeralRunner{idle}, jobTimes{firstSeen: planNow.Add(-5 * time.Second)}, []string{"a"},
		},
		"the idle runner can't take a held job": {
			1, nil, []*actionsv1alpha1.EphemeralRunner{idle}, jobTimes{firstSeen: fresh.firstSeen, held: planNow.Add(-time.Hour)},
			[]string{"a"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			jobs := append([]forgejo.Job{waitingJob(3, "b"), waitingJob(2, "a")}, tc.running...)
			p := planScale(jobs, tc.runners, map[string]jobTimes{"a": tc.timesOfA, "b": fresh}, tc.minRunners, 10, nil, "h", time.Time{}, planNow)
			if got := p.nextPoll(3 * time.Second); got != 3*time.Second {
				t.Errorf("nextPoll = %v, want no later than usual", got)
			}
			if got := handles(p.BindJobs); !slices.Equal(got, tc.want) || p.LeftToIdle != 2-len(tc.want) {
				t.Errorf("BindJobs = %v, LeftToIdle = %d, want %v", got, p.LeftToIdle, tc.want)
			}
		})
	}
}

func TestPlanScaleKeepsMinRunnersIdleWithinMax(t *testing.T) {
	runners := []*actionsv1alpha1.EphemeralRunner{
		runnerFor("idle-0", "", "h", actionsv1alpha1.EphemeralRunnerRegistered, time.Minute),
		runnerFor("busy", "", "h", actionsv1alpha1.EphemeralRunnerRunning, time.Minute),
	}
	if p := planScale(nil, runners, nil, 3, 10, nil, "h", time.Time{}, planNow); p.NewIdle != 2 {
		t.Errorf("NewIdle = %d, want 2 (a running runner is not idle)", p.NewIdle)
	}
	if p := planScale(nil, runners, nil, 3, 3, nil, "h", time.Time{}, planNow); p.NewIdle != 1 {
		t.Errorf("NewIdle = %d, want 1 (capped by max)", p.NewIdle)
	}
}

func TestPlanScaleDeletesFinishedRunners(t *testing.T) {
	runners := []*actionsv1alpha1.EphemeralRunner{
		runnerFor("ok", "a", "h", actionsv1alpha1.EphemeralRunnerSucceeded, time.Minute),
		runnerFor("failed-new", "b", "h", actionsv1alpha1.EphemeralRunnerFailed, time.Minute),
		runnerFor("failed-old", "c", "h", actionsv1alpha1.EphemeralRunnerFailed, 2*time.Hour),
	}
	p := planScale(nil, runners, nil, 0, 10, nil, "h", time.Time{}, planNow)
	if got := names(p.Delete); !slices.Equal(got, []string{"ok", "failed-old"}) {
		t.Errorf("Delete = %v, want [ok failed-old] (failed runners are kept an hour)", got)
	}
	if p.Current != 0 {
		t.Errorf("Current = %d, finished runners don't count", p.Current)
	}
}

func TestPlanScaleRetriesAWaitingJobAfterItsRunnerFailed(t *testing.T) {
	for age, want := range map[time.Duration][]string{30 * time.Second: nil, 2 * time.Minute: {"r-a"}} {
		runners := []*actionsv1alpha1.EphemeralRunner{
			runnerFor("r-a", "a", "h", actionsv1alpha1.EphemeralRunnerFailed, age),
		}
		p := planScale([]forgejo.Job{waitingJob(1, "a"), waitingJob(2, "b")}, runners, nil, 0, 1, nil, "h", time.Time{}, planNow)
		if got := names(p.Delete); !slices.Equal(got, want) {
			t.Errorf("after %v: Delete = %v, want %v", age, got, want)
		}
		if len(p.BindJobs) != 1 || p.BindJobs[0].Handle != "b" {
			t.Errorf("after %v: BindJobs = %v, want b: a's failed runner takes no slot", age, p.BindJobs)
		}
	}
}

func TestPlanScaleStartsNoSecondRunnerWhileTheFirstIsDeleted(t *testing.T) {
	er := runnerFor("r-a", "a", "h", actionsv1alpha1.EphemeralRunnerFailed, time.Minute)
	er.DeletionTimestamp = &metav1.Time{Time: planNow}
	p := planScale([]forgejo.Job{waitingJob(1, "a")}, []*actionsv1alpha1.EphemeralRunner{er}, nil, 0, 10, nil, "h", time.Time{}, planNow)
	if len(p.BindJobs) != 0 {
		t.Errorf("BindJobs = %v, want none", p.BindJobs)
	}
}

func TestLostItsJobGivesTheRunnerTimeToStart(t *testing.T) {
	for _, tc := range []struct {
		age, sinceWaiting time.Duration
		want              bool
	}{
		{0, time.Hour, false},
		{2 * boundRunnerGrace, time.Hour, true},
		// A held job was released a moment ago: its old runner just got it.
		{time.Hour, time.Second, false},
	} {
		er := runnerFor("r-a", "a", "h", actionsv1alpha1.EphemeralRunnerPending, tc.age)
		got, err := (&RunnerScaleSetReconciler{}).lostItsJob(
			t.Context(), nil, forgejo.Scope{}, er, planNow.Add(-tc.sinceWaiting), planNow)
		if err != nil || got != tc.want {
			t.Errorf("%+v: lostItsJob = %v, %v", tc, got, err)
		}
	}
}

// onlineFor is a runner that has been asking for its job for d.
func onlineFor(jobID int64, handle string, d time.Duration) *actionsv1alpha1.EphemeralRunner {
	er := runnerFor("r-"+handle, handle, "h", actionsv1alpha1.EphemeralRunnerRegistered, time.Hour)
	er.Spec.JobID = jobID
	er.Status.Conditions = []metav1.Condition{{
		Type: ConditionWaitingForJob, Status: metav1.ConditionTrue,
		LastTransitionTime: metav1.Time{Time: planNow.Add(-d)},
	}}
	return er
}

func TestPlanScaleGivesSlotsOfHeldJobsToOthers(t *testing.T) {
	runners := []*actionsv1alpha1.EphemeralRunner{
		onlineFor(1, "a", time.Minute), onlineFor(2, "b", time.Minute), onlineFor(3, "c", time.Second),
	}
	jobs := []forgejo.Job{waitingJob(1, "a"), waitingJob(2, "b"), waitingJob(3, "c")}

	p := planScale(jobs, runners, nil, 0, 3, nil, "h", time.Time{}, planNow)
	if len(p.Release) != 0 {
		t.Errorf("Release = %v, want none: nobody needs the slots", names(p.Release))
	}
	jobs = append(jobs, waitingJob(4, "d"))
	p = planScale(jobs, runners, nil, 0, 3, nil, "h", time.Time{}, planNow)
	if got := names(p.Release); !slices.Equal(got, []string{"r-b"}) {
		t.Errorf("Release = %v, want [r-b]: one slot, the newest held job, not c, which just came online", got)
	}
	if len(p.BindJobs) != 0 {
		t.Errorf("BindJobs = %v before the slot is free", handles(p.BindJobs))
	}
	p = planScale(jobs, runners, nil, 0, 4, nil, "h", time.Time{}, planNow)
	if len(p.Release) != 0 || !slices.Equal(handles(p.BindJobs), []string{"d"}) {
		t.Errorf("Release = %v, BindJobs = %v, want only d bound: a slot is free", names(p.Release), handles(p.BindJobs))
	}
}

func TestPlanScaleTriesHeldJobsAgain(t *testing.T) {
	jobs := []forgejo.Job{waitingJob(1, "a"), waitingJob(2, "b"), waitingJob(3, "c"), waitingJob(4, "d"), waitingJob(5, "e")}
	held := func(a, b time.Duration) map[string]jobTimes {
		return map[string]jobTimes{"a": {held: planNow.Add(-a)}, "b": {held: planNow.Add(-b)}}
	}
	trying := runnerFor("r-b", "b", "h", actionsv1alpha1.EphemeralRunnerRegistered, time.Second)
	for _, tc := range []struct {
		name    string
		times   map[string]jobTimes
		runners []*actionsv1alpha1.EphemeralRunner
		max     int
		want    []string
	}{
		{"not yet", held(time.Second, time.Second), nil, 2, []string{"c", "d"}},
		{"the longest ago, one at a time", held(2*time.Minute, 3*time.Minute), nil, 2, []string{"b", "c"}},
		{"none while one is being tried", held(2*time.Minute, 3*time.Minute),
			[]*actionsv1alpha1.EphemeralRunner{trying}, 2, []string{"c"}},
		{"not yet, another one was tried a moment ago", held(time.Second, 3*time.Minute), nil, 2, []string{"c", "d"}},
		{"all when there is room", held(time.Second, 2*time.Second), nil, 5, []string{"c", "d", "e", "b", "a"}},
	} {
		p := planScale(jobs, tc.runners, tc.times, 0, tc.max, nil, "h", time.Time{}, planNow)
		if got := handles(p.BindJobs); !slices.Equal(got, tc.want) {
			t.Errorf("%s: BindJobs = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// simulate runs a scale set for an hour, in polls of 3 seconds, against a Forgejo
// that gives job to its runner once runnable says so, and returns when each job
// started. A runner needs startup to come online, and a job runs for 10 seconds.
func simulate(
	t *testing.T, jobs []forgejo.Job, maxRunners int, startup time.Duration, runnable func(id int64, at time.Duration) bool,
) map[int64]time.Duration {
	t.Helper()
	var tr jobTracker
	key := types.NamespacedName{Name: "set"}
	started := map[int64]time.Duration{}
	var runners []*actionsv1alpha1.EphemeralRunner
	for at := time.Duration(0); at < time.Hour; at += 3 * time.Second {
		now := planNow.Add(at)
		runners = slices.DeleteFunc(runners, func(er *actionsv1alpha1.EphemeralRunner) bool {
			start, ok := started[er.Spec.JobID]
			return !er.DeletionTimestamp.IsZero() || ok && at-start >= 10*time.Second
		})
		for _, er := range runners {
			_, running := started[er.Spec.JobID]
			if running || now.Sub(er.CreationTimestamp.Time) < startup {
				continue
			}
			meta.SetStatusCondition(&er.Status.Conditions, metav1.Condition{
				Type: ConditionWaitingForJob, Status: metav1.ConditionTrue, LastTransitionTime: metav1.Time{Time: now},
			})
			if runnable(er.Spec.JobID, at) {
				started[er.Spec.JobID] = at
				er.Status.Phase = actionsv1alpha1.EphemeralRunnerRunning
			}
		}
		var waiting []forgejo.Job
		for _, j := range jobs {
			if _, ok := started[j.ID]; !ok {
				waiting = append(waiting, j)
			}
		}
		p := planScale(waiting, runners, tr.update(key, waiting, now), 0, maxRunners, nil, "h", time.Time{}, now)
		for _, er := range p.Release {
			tr.markHeld(key, er.Spec.JobHandle, now)
			// It takes until the next poll to clean up after it.
			er.DeletionTimestamp = &metav1.Time{Time: now}
		}
		for _, j := range p.BindJobs {
			er := runnerFor(j.Handle, j.Handle, "h", actionsv1alpha1.EphemeralRunnerRegistered, 0)
			er.CreationTimestamp.Time = now
			er.Spec.JobID = j.ID
			runners = append(runners, er)
		}
	}
	return started
}

func TestHeldJobsNeverStarveAJob(t *testing.T) {
	for _, maxRunners := range []int{1, 3} {
		for _, startup := range []time.Duration{5 * time.Second, 55 * time.Second} {
			var jobs []forgejo.Job
			for id := int64(1); id <= 10; id++ {
				jobs = append(jobs, waitingJob(id, fmt.Sprint(id)))
			}

			// Something this set can't see holds job 1 for ten minutes, and
			// all the others wait for job 1.
			released := 10 * time.Minute
			started := simulate(t, jobs, maxRunners, startup, func(id int64, at time.Duration) bool {
				return id == 1 && at >= released
			})
			if at, ok := started[1]; !ok || at > released+20*time.Minute {
				t.Errorf("max %d, startup %v: released job started at %v (%v)", maxRunners, startup, at, ok)
			}

			// A single job that can run, among jobs that never can.
			started = simulate(t, jobs, maxRunners, startup, func(id int64, _ time.Duration) bool { return id == 10 })
			if at, ok := started[10]; !ok || at > 20*time.Minute {
				t.Errorf("max %d, startup %v: runnable job started at %v (%v)", maxRunners, startup, at, ok)
			}
		}
	}
}

func TestHeldJobsGiveWayToAJobThatComesLater(t *testing.T) {
	var jobs []forgejo.Job
	for id := int64(1); id <= 10; id++ {
		jobs = append(jobs, waitingJob(id, fmt.Sprint(id)))
	}
	times := map[string]jobTimes{}
	for i, j := range jobs {
		times[j.Handle] = jobTimes{held: planNow.Add(-time.Duration(i+1) * 20 * time.Second)}
	}
	// Most of them were tried long ago, but one of them 20 seconds ago: it is
	// the new job's turn.
	p := planScale(append(jobs, waitingJob(11, "new")), nil, times, 0, 1, nil, "h", time.Time{}, planNow)
	if got := handles(p.BindJobs); !slices.Equal(got, []string{"new"}) {
		t.Errorf("BindJobs = %v, want [new]", got)
	}

	// The same while the runner of the job tried last is being deleted.
	gone := onlineFor(1, "a", time.Minute)
	gone.DeletionTimestamp = &metav1.Time{Time: planNow}
	p = planScale([]forgejo.Job{waitingJob(1, "a"), waitingJob(2, "b"), waitingJob(3, "new")},
		[]*actionsv1alpha1.EphemeralRunner{gone},
		map[string]jobTimes{"a": {held: planNow.Add(-time.Second)}, "b": {held: planNow.Add(-2 * time.Minute)}},
		0, 1, nil, "h", time.Time{}, planNow)
	if got := handles(p.BindJobs); !slices.Equal(got, []string{"new"}) {
		t.Errorf("BindJobs = %v, want [new] while a's runner is being deleted", got)
	}
}

func TestPlanScaleSharesSlotsBetweenRepositories(t *testing.T) {
	inRepo := func(repo, id int64, handle, status string) forgejo.Job {
		return forgejo.Job{ID: id, RepoID: repo, Handle: handle, Status: status, RunsOn: []string{"docker"}}
	}
	jobs := []forgejo.Job{
		inRepo(1, 1, "a1", "running"), inRepo(1, 2, "a2", forgejo.JobStatusWaiting),
		inRepo(1, 3, "a3", forgejo.JobStatusWaiting), inRepo(1, 4, "a4", forgejo.JobStatusWaiting),
		inRepo(2, 5, "b1", forgejo.JobStatusWaiting), inRepo(2, 6, "b2", forgejo.JobStatusWaiting),
		inRepo(3, 7, "c1", forgejo.JobStatusWaiting),
	}
	runners := []*actionsv1alpha1.EphemeralRunner{
		runnerFor("r-a1", "a1", "h", actionsv1alpha1.EphemeralRunnerRunning, time.Minute),
	}
	p := planScale(jobs, runners, nil, 0, 5, nil, "h", time.Time{}, planNow)
	if got := handles(p.BindJobs); !slices.Equal(got, []string{"b1", "c1", "a2", "b2"}) {
		t.Errorf("BindJobs = %v, want [b1 c1 a2 b2]", got)
	}
}

func TestPlanScaleReplacesOnlyIdleRunnersOnTemplateChange(t *testing.T) {
	runners := []*actionsv1alpha1.EphemeralRunner{
		runnerFor("idle-old", "", "old", actionsv1alpha1.EphemeralRunnerRegistered, time.Minute),
		runnerFor("busy-old", "", "old", actionsv1alpha1.EphemeralRunnerRunning, time.Minute),
		runnerFor("bound-old", "a", "old", actionsv1alpha1.EphemeralRunnerRegistered, time.Minute),
	}
	p := planScale([]forgejo.Job{waitingJob(1, "a")}, runners, nil, 1, 10, nil, "new", time.Time{}, planNow)
	if got := names(p.Retire); !slices.Equal(got, []string{"idle-old"}) || len(p.Delete) != 0 {
		t.Errorf("Retire = %v, Delete = %v, want only the idle runner to retire", got, names(p.Delete))
	}
	if p.NewIdle != 1 {
		t.Errorf("NewIdle = %d, want 1 to replace it", p.NewIdle)
	}
	// It may turn out to be busy, so it holds its slot until it is gone.
	if p := planScale(nil, runners[:1], nil, 1, 1, nil, "new", time.Time{}, planNow); p.NewIdle != 0 {
		t.Errorf("NewIdle = %d, want 0 while the old runner holds the only slot", p.NewIdle)
	}
}

func TestPlanScaleRetiresIdleRunnersAboveMin(t *testing.T) {
	runners := []*actionsv1alpha1.EphemeralRunner{
		runnerFor("idle-0", "", "h", actionsv1alpha1.EphemeralRunnerPending, time.Minute),
		runnerFor("idle-1", "", "h", actionsv1alpha1.EphemeralRunnerRegistered, time.Minute),
		onlineIdle("idle-3", "h", actionsv1alpha1.EphemeralRunnerRegistered),
		onlineIdle("idle-2", "h", actionsv1alpha1.EphemeralRunnerRegistered),
		runnerFor("busy", "", "h", actionsv1alpha1.EphemeralRunnerRunning, time.Minute),
	}
	for minRunners, want := range map[int][]string{
		4: nil, 2: {"idle-1", "idle-0"}, 1: {"idle-3", "idle-1", "idle-0"}, 0: {"idle-2", "idle-3", "idle-1", "idle-0"},
	} {
		p := planScale(nil, runners, nil, minRunners, 10, nil, "h", time.Time{}, planNow)
		if got := names(p.Retire); !slices.Equal(got, want) || p.NewIdle != 0 {
			t.Errorf("min %d: Retire = %v, NewIdle = %d, want %v and 0", minRunners, got, p.NewIdle, want)
		}
	}
}

func TestPlanScalePausesAfterAnIdleRunnerFailed(t *testing.T) {
	failed := func(name string, age time.Duration) *actionsv1alpha1.EphemeralRunner {
		return runnerFor(name, "", "h", actionsv1alpha1.EphemeralRunnerFailed, age)
	}
	p := planScale(nil, []*actionsv1alpha1.EphemeralRunner{failed("idle-0", 30*time.Second)}, nil, 1, 10, nil, "h", time.Time{}, planNow)
	if p.NewIdle != 0 || len(p.Delete) != 0 {
		t.Errorf("NewIdle = %d, Delete = %v, want nothing yet", p.NewIdle, names(p.Delete))
	}
	p = planScale(nil, []*actionsv1alpha1.EphemeralRunner{
		failed("idle-0", 3*time.Minute), failed("idle-1", 2*time.Minute),
	}, nil, 1, 10, nil, "h", time.Time{}, planNow)
	if got := names(p.Delete); p.NewIdle != 1 || !slices.Equal(got, []string{"idle-0"}) {
		t.Errorf("NewIdle = %d, Delete = %v, want 1 and [idle-0]: the newest is kept", p.NewIdle, got)
	}
}

func TestPlanScaleChecksBoundRunnersWhoseJobStoppedWaiting(t *testing.T) {
	runners := []*actionsv1alpha1.EphemeralRunner{
		runnerFor("lost", "gone", "h", actionsv1alpha1.EphemeralRunnerRegistered, time.Minute),
		runnerFor("busy", "gone2", "h", actionsv1alpha1.EphemeralRunnerRunning, time.Minute),
		runnerFor("waiting", "a", "h", actionsv1alpha1.EphemeralRunnerRegistered, time.Minute),
	}
	p := planScale([]forgejo.Job{waitingJob(1, "a")}, runners, nil, 0, 10, nil, "h", time.Time{}, planNow)
	if got := names(p.CheckBound); !slices.Equal(got, []string{"lost"}) {
		t.Errorf("CheckBound = %v, want [lost]", got)
	}
	if len(p.BindJobs) != 0 || p.Running != 1 {
		t.Errorf("BindJobs=%v Running=%d", handles(p.BindJobs), p.Running)
	}
}

func TestServable(t *testing.T) {
	names := labelNames([]string{"docker:docker://node:24", "ubuntu-latest:docker://x", "native:host", "docker:docker://dup"})
	if !slices.Equal(names, []string{"docker", "ubuntu-latest", "native"}) {
		t.Fatalf("labelNames = %v", names)
	}
	for _, tc := range []struct {
		runsOn []string
		want   bool
	}{
		{[]string{"docker"}, true},
		{[]string{"docker", "ubuntu-latest"}, true},
		{[]string{"docker", "gpu"}, false},
		{nil, false},
	} {
		if got := servable(forgejo.Job{RunsOn: tc.runsOn}, names); got != tc.want {
			t.Errorf("servable(%v) = %v", tc.runsOn, got)
		}
	}
}

func TestRunnerNames(t *testing.T) {
	if a, b := boundRunnerName("linux", "h1"), boundRunnerName("linux", "h1"); a != b || len(a) != len("linux-")+10 {
		t.Errorf("boundRunnerName not stable or wrong length: %s %s", a, b)
	}
	if boundRunnerName("linux", "h1") == boundRunnerName("linux", "h2") {
		t.Error("different handles share a name")
	}
	existing := []*actionsv1alpha1.EphemeralRunner{{ObjectMeta: metav1.ObjectMeta{Name: "linux-idle-1"}}}
	if got := idleRunnerNames("linux", existing, 2); !slices.Equal(got, []string{"linux-idle-0", "linux-idle-2"}) {
		t.Errorf("idleRunnerNames = %v", got)
	}
}

func TestKeepFinishedWaitsForTheRerun(t *testing.T) {
	er := &actionsv1alpha1.EphemeralRunner{
		Status: actionsv1alpha1.EphemeralRunnerStatus{Phase: actionsv1alpha1.EphemeralRunnerSucceeded},
	}
	setRerunCondition(er, metav1.ConditionFalse, reasonRerunPending, "")
	if !keepFinished(er, false, nil, planNow) {
		t.Error("deleted before its job was started again")
	}
	setRerunCondition(er, metav1.ConditionTrue, "Started", "")
	if keepFinished(er, false, nil, planNow) {
		t.Error("kept although its job was started again")
	}
}
