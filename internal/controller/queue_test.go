package controller

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	actionsv1alpha1 "github.com/duchaineo1/forgejo-runner-operator/api/v1alpha1"
	"github.com/duchaineo1/forgejo-runner-operator/internal/forgejo"
)

func TestJobPriority(t *testing.T) {
	rules, needRuns := compilePriorities([]actionsv1alpha1.JobPriority{
		{Priority: 100, Workflows: []string{"deploy.yml", "release*"}, Refs: []string{"main"}},
		{Priority: 50, Repositories: []string{"acme/web"}, Jobs: []string{"test (*)"}},
		{Priority: 10, Repositories: []string{"acme/*"}, Events: []string{"push"}},
		{Priority: -10, Events: []string{"schedule"}},
		{Priority: 1, Repositories: []string{"a.b/c"}},
	})
	if !needRuns {
		t.Error("needRuns = false, want true: there are rules by workflow")
	}
	for name, tc := range map[string]struct {
		repository, job string
		run             forgejo.Run
		want            int32
	}{
		"all fields match":          {"x/y", "j", forgejo.Run{WorkflowID: "release-2.yml", Ref: "main"}, 100},
		"one field does not":        {"x/y", "j", forgejo.Run{WorkflowID: "deploy.yml", Ref: "main-2"}, 0},
		"brackets are no pattern":   {"acme/web", "test (1.26)", forgejo.Run{}, 50},
		"the first match counts":    {"acme/web", "test (1)", forgejo.Run{Event: "push"}, 50},
		"a later rule":              {"acme/api", "j", forgejo.Run{Event: "push"}, 10},
		"negative":                  {"x/y", "j", forgejo.Run{Event: "schedule"}, -10},
		"unknown run, no run rules": {"acme/api", "j", forgejo.Run{}, 0},
		"a dot is a dot":            {"aXb/c", "j", forgejo.Run{}, 0},
	} {
		if got := jobPriority(rules, forgejo.Job{Name: tc.job}, tc.repository, tc.run); got != tc.want {
			t.Errorf("%s: priority = %d, want %d", name, got, tc.want)
		}
	}
	if _, needRuns := compilePriorities([]actionsv1alpha1.JobPriority{{Jobs: []string{"a"}}}); needRuns {
		t.Error("needRuns = true for rules by job name only")
	}
}

func TestPlanScaleStartsHigherPrioritiesFirst(t *testing.T) {
	jobs := []forgejo.Job{waitingJob(1, "low"), waitingJob(2, "a1"), waitingJob(3, "a2"), waitingJob(4, "b"), waitingJob(5, "top")}
	jobs[0].RepoID, jobs[1].RepoID, jobs[2].RepoID, jobs[3].RepoID, jobs[4].RepoID = 3, 1, 1, 2, 1
	times := map[string]jobTimes{
		"low": {priority: -1, firstSeen: planNow}, "top": {priority: 5, firstSeen: planNow},
		"a1": {firstSeen: planNow}, "a2": {firstSeen: planNow}, "b": {firstSeen: planNow},
	}
	p := planScale(jobs, nil, times, 0, 5, nil, "h", time.Time{}, planNow)
	if got := handles(p.BindJobs); !slices.Equal(got, []string{"top", "b", "a1", "a2", "low"}) {
		t.Errorf("BindJobs = %v: want top first, then b, whose repository has no runner, low last", got)
	}
}

// The jobs that wait for the slots of idle runners wait for what those wait for.
func TestPlanScaleExplainsSlotsHeldByIdleRunners(t *testing.T) {
	stuck := runnerFor("idle-0", "", "h", actionsv1alpha1.EphemeralRunnerRegistered, time.Minute)
	stuck.Status.Conditions = []metav1.Condition{{
		Type: ConditionPodStarted, Status: metav1.ConditionFalse, Reason: "ImagePullBackOff",
	}}
	p := planScale([]forgejo.Job{waitingJob(1, "a"), waitingJob(2, "b")}, []*actionsv1alpha1.EphemeralRunner{stuck},
		nil, 1, 1, nil, "h", time.Time{}, planNow)
	if p.Queue[0].Reason != reasonRunnerNotStarted || p.Queue[1].Reason != reasonMaxRunnersReached {
		t.Errorf("Queue = %+v, want a to wait for idle-0 and b for a slot", p.Queue)
	}

	held := map[string]jobTimes{"a": {held: planNow}}
	p = planScale([]forgejo.Job{waitingJob(1, "a")}, []*actionsv1alpha1.EphemeralRunner{stuck},
		held, 1, 1, nil, "h", time.Time{}, planNow)
	if p.Queue[0].Reason != reasonHeldByForgejo {
		t.Errorf("Queue = %+v, want a to be held", p.Queue)
	}

	// idle-0 has just taken a job, and doesn't show it yet.
	taken := waitingJob(1, "a")
	taken.Status = forgejo.JobStatusRunning
	ready := onlineIdle("idle-0", "h", actionsv1alpha1.EphemeralRunnerRegistered)
	p = planScale([]forgejo.Job{taken, waitingJob(2, "b")}, []*actionsv1alpha1.EphemeralRunner{ready},
		nil, 1, 1, nil, "h", time.Time{}, planNow)
	if p.Queue[0].Reason != reasonMaxRunnersReached {
		t.Errorf("Queue = %+v, want b to wait for a slot", p.Queue)
	}
}

func TestPlanScaleGivesLowPrioritiesATurn(t *testing.T) {
	jobs := []forgejo.Job{waitingJob(1, "low"), waitingJob(2, "high-1"), waitingJob(3, "high-2")}
	for name, tc := range map[string]struct {
		lowWaited, lastTurn time.Duration
		max                 int
		want                []string
		turn                bool
	}{
		"waited long enough":   {10 * time.Minute, 10 * time.Minute, 2, []string{"low", "high-1"}, true},
		"not long enough":      {9 * time.Minute, time.Hour, 2, []string{"high-1", "high-2"}, false},
		"another had its turn": {time.Hour, 9 * time.Minute, 2, []string{"high-1", "high-2"}, false},
		"a slot for each":      {time.Hour, time.Hour, 3, []string{"high-1", "high-2", "low"}, false},
	} {
		times := map[string]jobTimes{
			"low":    {firstSeen: planNow.Add(-tc.lowWaited)},
			"high-1": {priority: 1, firstSeen: planNow}, "high-2": {priority: 1, firstSeen: planNow},
		}
		p := planScale(jobs, nil, times, 0, tc.max, nil, "h", planNow.Add(-tc.lastTurn), planNow)
		if got := handles(p.BindJobs); !slices.Equal(got, tc.want) || p.Turn != tc.turn {
			t.Errorf("%s: BindJobs = %v, Turn = %v, want %v, %v", name, got, p.Turn, tc.want, tc.turn)
		}
	}
}

func TestPlanScaleTurnSkipsNewJobsAndCountsForItsRepository(t *testing.T) {
	jobs := []forgejo.Job{waitingJob(1, "low-new"), waitingJob(2, "low-old"), waitingJob(3, "high-a"), waitingJob(4, "high-b")}
	jobs[1].RepoID, jobs[2].RepoID, jobs[3].RepoID = 1, 1, 2
	times := map[string]jobTimes{
		"low-new": {firstSeen: planNow}, "low-old": {firstSeen: planNow.Add(-time.Hour)},
		"high-a": {priority: 1, firstSeen: planNow}, "high-b": {priority: 1, firstSeen: planNow},
	}
	p := planScale(jobs, nil, times, 0, 2, nil, "h", time.Time{}, planNow)
	if got := handles(p.BindJobs); !slices.Equal(got, []string{"low-old", "high-b"}) {
		t.Errorf("BindJobs = %v, want [low-old high-b]: high-a is of the repository that had the turn", got)
	}
}

func TestPlanScaleExplainsTheQueue(t *testing.T) {
	var jobs []forgejo.Job
	for i, handle := range []string{"starting", "stuck", "failed", "held", "leaving", "next", "last", "tried"} {
		j := waitingJob(int64(i+1), handle)
		j.Name = handle
		jobs = append(jobs, j)
	}
	runner := func(handle string) *actionsv1alpha1.EphemeralRunner {
		return runnerFor("r-"+handle, handle, "h", actionsv1alpha1.EphemeralRunnerRegistered, 30*time.Second)
	}
	stuck, failed, held, leaving := runner("stuck"), runner("failed"), runner("held"), runner("leaving")
	stuck.Status.Conditions = []metav1.Condition{{
		Type: ConditionPodStarted, Status: metav1.ConditionFalse, Reason: "Unschedulable", Message: strings.Repeat("ы", 400),
	}}
	failed.Status.Phase, failed.Status.Message = actionsv1alpha1.EphemeralRunnerFailed, "boom"
	held.Status.Conditions = []metav1.Condition{{
		Type: ConditionWaitingForJob, Status: metav1.ConditionTrue,
		LastTransitionTime: metav1.Time{Time: planNow.Add(-heldAfter)},
	}}
	leaving.DeletionTimestamp = &metav1.Time{Time: planNow}

	p := planScale(jobs, []*actionsv1alpha1.EphemeralRunner{runner("starting"), stuck, failed, held, leaving},
		map[string]jobTimes{"last": {priority: -1}, "next": {repository: "acme/web", firstSeen: planNow}, "tried": {held: planNow}},
		0, 4, nil, "h", planNow, planNow)
	want := []string{
		"starting RunnerStarting", "stuck RunnerNotStarted", "failed RunnerFailed", "held HeldByForgejo",
		"leaving RunnerStarting", "next RunnerStarting", "last MaxRunnersReached", "tried HeldByForgejo",
	}
	var got []string
	for _, q := range p.Queue {
		got = append(got, q.Name+" "+q.Reason)
	}
	if !slices.Equal(got, want) {
		t.Errorf("Queue = %q, want %q", got, want)
	}
	if n := len([]rune(p.Queue[1].Message)); n != maxQueueMessage+1 {
		t.Errorf("the kubelet's message has %d characters, want it cut", n)
	}
	if q := p.Queue[5]; q.Repository != "acme/web" || !q.Since.Time.Equal(planNow) || p.Queue[6].Priority != -1 {
		t.Errorf("Queue[5:7] = %+v, want repository, since and priority set", p.Queue[5:7])
	}
	if p.Reasons[reasonRunnerStarting] != 3 || p.Reasons[reasonHeldByForgejo] != 2 {
		t.Errorf("Reasons = %v", p.Reasons)
	}
}

func TestQueueIsLimited(t *testing.T) {
	var jobs []forgejo.Job
	for i := range int64(30) {
		jobs = append(jobs, waitingJob(i, fmt.Sprint("h", i)))
	}
	p := planScale(jobs, nil, nil, 0, 5, nil, "h", time.Time{}, planNow)
	p.addBlocked([]forgejo.Job{{ID: 99}}, nil)
	if len(p.Queue) != maxQueueShown || p.Reasons[reasonMaxRunnersReached] != 25 || p.Reasons[reasonNeedsOtherJobs] != 1 {
		t.Errorf("%d jobs in Queue, Reasons = %v, want %d jobs and all 31 counted", len(p.Queue), p.Reasons, maxQueueShown)
	}
}
