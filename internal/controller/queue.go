package controller

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	actionsv1alpha1 "github.com/duchaineo1/forgejo-runner-operator/api/v1alpha1"
	"github.com/duchaineo1/forgejo-runner-operator/internal/forgejo"
)

// maxQueueShown is how many jobs status.queue lists.
const maxQueueShown = 20

// maxQueueMessage limits a message in status.queue. The kubelet's can be long.
const maxQueueMessage = 300

// Why a job has not started.
const (
	reasonRunnerStarting    = "RunnerStarting"
	reasonRunnerNotStarted  = "RunnerNotStarted"
	reasonRunnerFailed      = "RunnerFailed"
	reasonMaxRunnersReached = "MaxRunnersReached"
	reasonHeldByForgejo     = "HeldByForgejo"
	reasonNeedsOtherJobs    = "NeedsOtherJobs"
)

var queueReasons = []string{
	reasonRunnerStarting, reasonRunnerNotStarted, reasonRunnerFailed,
	reasonMaxRunnersReached, reasonHeldByForgejo, reasonNeedsOtherJobs,
}

// priorityRule is a compiled JobPriority. A nil field matches everything.
type priorityRule struct {
	priority                                    int32
	repositories, jobs, workflows, events, refs *regexp.Regexp
}

// compilePriorities prepares rules, and reports whether any needs to know the
// job's run.
func compilePriorities(rules []actionsv1alpha1.JobPriority) (out []priorityRule, needRuns bool) {
	for _, r := range rules {
		out = append(out, priorityRule{
			priority: r.Priority, repositories: anyOf(r.Repositories), jobs: anyOf(r.Jobs),
			workflows: anyOf(r.Workflows), events: anyOf(r.Events), refs: anyOf(r.Refs),
		})
		needRuns = needRuns || len(r.Workflows)+len(r.Events)+len(r.Refs) > 0
	}
	return out, needRuns
}

// anyOf matches the whole of one of patterns, in which * is any text.
func anyOf(patterns []string) *regexp.Regexp {
	if len(patterns) == 0 {
		return nil
	}
	quoted := make([]string, len(patterns))
	for i, p := range patterns {
		quoted[i] = strings.ReplaceAll(regexp.QuoteMeta(p), `\*`, `.*`)
	}
	return regexp.MustCompile(`^(?s:` + strings.Join(quoted, "|") + `)$`)
}

// jobPriority returns the priority of the first rule that matches. What is not
// known about a job is empty, which only * matches.
func jobPriority(rules []priorityRule, job forgejo.Job, repository string, run forgejo.Run) int32 {
	for _, r := range rules {
		matches := func(re *regexp.Regexp, s string) bool { return re == nil || re.MatchString(s) }
		if matches(r.repositories, repository) && matches(r.jobs, job.Name) &&
			matches(r.workflows, run.WorkflowID) && matches(r.events, run.Event) && matches(r.refs, run.Ref) {
			return r.priority
		}
	}
	return 0
}

// explainQueue fills in Queue and Reasons. waiting are all waiting jobs, unbound
// the ones that compete for the slots, next those that didn't get one, in order.
// idle are the runners without a job, which may hold the slots.
func (p *scalePlan) explainQueue(
	waiting, unbound, next []forgejo.Job, runners, idle []*actionsv1alpha1.EphemeralRunner,
	times map[string]jobTimes, maxRunners int, now time.Time,
) {
	runnerOf := map[string]*actionsv1alpha1.EphemeralRunner{}
	for _, er := range runners {
		if er.Spec.JobHandle != "" {
			runnerOf[er.Spec.JobHandle] = er
		}
	}
	getsRunner := map[string]bool{}
	for _, j := range p.BindJobs {
		getsRunner[j.Handle] = true
	}
	// These would run on the idle runners, if those were ready and Forgejo
	// handed the jobs out.
	for i, j := range next[:min(len(next), len(idle))] {
		if times[j.Handle].held.IsZero() {
			runnerOf[j.Handle] = idle[i]
		}
	}
	competes := map[string]bool{}
	for _, j := range unbound {
		competes[j.Handle] = true
	}
	p.Reasons = map[string]int{}
	explained := map[string][2]string{}
	var order []forgejo.Job
	for _, j := range waiting {
		var reason, message string
		switch er := runnerOf[j.Handle]; {
		case er != nil:
			reason, message = explainRunner(er, now)
		case !competes[j.Handle]:
			reason, message = reasonRunnerStarting, "an idle runner is about to take it"
		case getsRunner[j.Handle]:
			reason, message = reasonRunnerStarting, "its runner is being created"
		case !times[j.Handle].held.IsZero():
			reason, message = reasonHeldByForgejo, "Forgejo did not hand it out when it was last tried, "+
				"most likely because of its concurrency group; other jobs use the runners"
		default:
			reason, message = reasonMaxRunnersReached, fmt.Sprintf("the scale set has all its %d runners (maxRunners)", maxRunners)
		}
		p.Reasons[reason]++
		explained[j.Handle] = [2]string{reason, message}
		if !competes[j.Handle] {
			order = append(order, j)
		}
	}
	order = slices.Concat(order, p.BindJobs, next)
	for _, j := range order[:min(len(order), maxQueueShown)] {
		p.Queue = append(p.Queue, queuedJob(j, times[j.Handle], explained[j.Handle][0], explained[j.Handle][1]))
	}
}

// addBlocked adds jobs that Forgejo has not released yet to the end of the queue.
func (p *scalePlan) addBlocked(jobs []forgejo.Job, times map[int64]jobTimes) {
	for _, j := range jobs {
		p.Reasons[reasonNeedsOtherJobs]++
		message := "Forgejo has not released it yet"
		if len(j.Needs) > 0 {
			message = "it needs other jobs first: " + strings.Join(j.Needs, ", ")
		}
		if len(p.Queue) < maxQueueShown {
			p.Queue = append(p.Queue, queuedJob(j, times[j.ID], reasonNeedsOtherJobs, message))
		}
	}
}

func queuedJob(j forgejo.Job, t jobTimes, reason, message string) actionsv1alpha1.QueuedJob {
	if r := []rune(message); len(r) > maxQueueMessage {
		message = string(r[:maxQueueMessage]) + "…"
	}
	q := actionsv1alpha1.QueuedJob{
		Repository: t.repository, Name: j.Name, URL: j.HTMLURL, Priority: t.priority, Reason: reason, Message: message,
	}
	if !t.firstSeen.IsZero() {
		q.Since = &metav1.Time{Time: t.firstSeen}
	}
	return q
}

// explainRunner tells why a waiting job's runner has not started it.
func explainRunner(er *actionsv1alpha1.EphemeralRunner, now time.Time) (reason, message string) {
	podStarted := meta.FindStatusCondition(er.Status.Conditions, ConditionPodStarted)
	switch {
	case er.Status.Phase == actionsv1alpha1.EphemeralRunnerFailed:
		return reasonRunnerFailed, fmt.Sprintf("runner %s failed, the job gets a new one: %s", er.Name, er.Status.Message)
	case !er.DeletionTimestamp.IsZero():
		return reasonRunnerStarting, fmt.Sprintf("runner %s is being removed, then the job gets a new one", er.Name)
	case podStarted != nil:
		return reasonRunnerNotStarted, fmt.Sprintf("runner %s can't start: %s: %s", er.Name, podStarted.Reason, podStarted.Message)
	case heldBack(er, now):
		return reasonHeldByForgejo, fmt.Sprintf("runner %s is ready, but Forgejo does not hand the job out, "+
			"most likely because another run of its concurrency group is not finished", er.Name)
	}
	return reasonRunnerStarting, fmt.Sprintf("runner %s is starting", er.Name)
}
