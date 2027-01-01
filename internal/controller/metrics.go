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
	"maps"
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/apimachinery/pkg/types"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	actionsv1alpha1 "github.com/duchaineo1/forgejo-runner-operator/api/v1alpha1"
	"github.com/duchaineo1/forgejo-runner-operator/internal/forgejo"
)

// The operator's own metrics, served with controller-runtime's on the
// manager's metrics endpoint. Documented in docs/metrics.md.
const (
	metricsNamespace  = "forgejo_runner_operator"
	scaleSetSubsystem = "scaleset"
)

// Metric label names.
const (
	metricLabelNamespace = "namespace"
	metricLabelScaleSet  = "scaleset"
)

// AnnotationJobFirstSeen records on a bound EphemeralRunner when the scale set
// first saw its job waiting, so queue time can be measured when the job starts.
const AnnotationJobFirstSeen = "actions.quotesystemx.github.io/job-first-seen"

// AnnotationJobAssigned records when an idle EphemeralRunner was given its job.
const AnnotationJobAssigned = "actions.quotesystemx.github.io/job-assigned"

// annotatedTime returns the time in an annotation of er, or its creation time.
func annotatedTime(er *actionsv1alpha1.EphemeralRunner, annotation string) time.Time {
	if t, err := time.Parse(time.RFC3339, er.Annotations[annotation]); err == nil {
		return t
	}
	return er.CreationTimestamp.Time
}

// jobAssigned returns since when the runner has had its job, or has been idle.
func jobAssigned(er *actionsv1alpha1.EphemeralRunner) time.Time {
	return annotatedTime(er, AnnotationJobAssigned)
}

// Results of a job besides its final status in Forgejo.
const (
	jobResultLost    = "lost"
	jobResultUnknown = "unknown"
)

// jobResults are all values of the result label.
var jobResults = []string{
	forgejo.JobStatusSuccess, forgejo.JobStatusFailure, forgejo.JobStatusCancelled, jobResultLost, jobResultUnknown,
}

var (
	scaleSetLabels = []string{metricLabelNamespace, metricLabelScaleSet}

	scaleSetWaitingJobs = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: metricsNamespace, Subsystem: scaleSetSubsystem, Name: "waiting_jobs",
		Help: "Jobs waiting in Forgejo that the scale set can serve.",
	}, scaleSetLabels)
	scaleSetQueuedJobs = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: metricsNamespace, Subsystem: scaleSetSubsystem, Name: "queued_jobs",
		Help: "Jobs for the scale set that have not started, by the reason why. " +
			"Includes the ones that need other jobs first, which are not in waiting_jobs.",
	}, append(scaleSetLabels, "reason"))
	scaleSetRunners = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: metricsNamespace, Subsystem: scaleSetSubsystem, Name: "runners",
		Help: "The scale set's runners, by state: idle (started, no job yet) or running.",
	}, append(scaleSetLabels, "state"))
	scaleSetMinRunners = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: metricsNamespace, Subsystem: scaleSetSubsystem, Name: "min_runners",
		Help: "The scale set's minRunners.",
	}, scaleSetLabels)
	scaleSetMaxRunners = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: metricsNamespace, Subsystem: scaleSetSubsystem, Name: "max_runners",
		Help: "The scale set's maxRunners.",
	}, scaleSetLabels)
	scaleSetReady = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: metricsNamespace, Subsystem: scaleSetSubsystem, Name: "ready",
		Help: "1 when the scale set's last poll of Forgejo succeeded, 0 otherwise.",
	}, scaleSetLabels)

	runnersCompleted = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace, Name: "runners_completed_total",
		Help: "EphemeralRunners that finished, by phase (Succeeded, Failed) and reason.",
	}, append(scaleSetLabels, "phase", "reason"))
	runnerStartup = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: metricsNamespace, Name: "runner_startup_seconds",
		Help: "For runners created for a job: time from the EphemeralRunner's " +
			"creation until Forgejo reports the runner busy with the job.",
		Buckets: []float64{1, 2, 3, 5, 7.5, 10, 15, 20, 30, 45, 60, 90, 120, 180, 300, 600},
	}, scaleSetLabels)
	jobQueue = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: metricsNamespace, Name: "job_queue_seconds",
		Help: "Time from the scale set first seeing a job waiting until a runner " +
			"it created starts the job.",
		Buckets: []float64{1, 2, 3, 5, 7.5, 10, 15, 20, 30, 45, 60, 90, 120, 180, 300, 600, 1200, 1800, 3600},
	}, scaleSetLabels)

	jobsCompleted = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace, Name: "jobs_completed_total",
		Help: "Jobs that ended, by repository and result: success, failure, cancelled, " +
			"lost (the runner failed in the middle of it) or unknown (Forgejo didn't tell).",
	}, append(scaleSetLabels, "repository", "result"))
	jobsRerun = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace, Name: "jobs_rerun_total",
		Help: "Jobs started again because their runner was lost, by repository.",
	}, append(scaleSetLabels, "repository"))
	jobDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: metricsNamespace, Name: "job_duration_seconds",
		Help:    "How long jobs that succeeded or failed ran, by repository.",
		Buckets: []float64{5, 15, 30, 60, 120, 300, 600, 1200, 1800, 3600, 7200, 14400},
	}, append(scaleSetLabels, "repository"))

	forgejoRequests = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace, Subsystem: "forgejo", Name: "requests_total",
		Help: "Forgejo API calls, by operation and HTTP status code (\"error\" when no answer came).",
	}, []string{"operation", "code"})
	forgejoRequestDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: metricsNamespace, Subsystem: "forgejo", Name: "request_duration_seconds",
		Help:    "Forgejo API call latency, by operation.",
		Buckets: prometheus.DefBuckets,
	}, []string{"operation"})

	// The vectors labelled by scale set, cleared when one is deleted.
	scaleSetVecs = []interface {
		DeletePartialMatch(prometheus.Labels) int
	}{
		scaleSetWaitingJobs, scaleSetQueuedJobs, scaleSetRunners, scaleSetMinRunners, scaleSetMaxRunners,
		scaleSetReady, runnersCompleted, runnerStartup, jobQueue, jobsCompleted, jobsRerun, jobDuration,
	}
)

func init() {
	ctrlmetrics.Registry.MustRegister(
		scaleSetWaitingJobs, scaleSetQueuedJobs, scaleSetRunners, scaleSetMinRunners, scaleSetMaxRunners, scaleSetReady,
		runnersCompleted, runnerStartup, jobQueue, jobsCompleted, jobsRerun, jobDuration,
		forgejoRequests, forgejoRequestDuration,
	)
}

// observeForgejoRequest is the forgejo.Observer of every client the
// operator builds.
func observeForgejoRequest(op string, code int, d time.Duration) {
	label := "error"
	if code != 0 {
		label = strconv.Itoa(code)
	}
	forgejoRequests.WithLabelValues(op, label).Inc()
	forgejoRequestDuration.WithLabelValues(op).Observe(d.Seconds())
}

var _ forgejo.Observer = observeForgejoRequest

// recordScaleSetStatus publishes a scale set's status counts and limits.
func recordScaleSetStatus(rss *actionsv1alpha1.RunnerScaleSet) {
	ns, name := rss.Namespace, rss.Name
	scaleSetWaitingJobs.WithLabelValues(ns, name).Set(float64(rss.Status.WaitingJobs))
	scaleSetRunners.WithLabelValues(ns, name, "idle").Set(float64(rss.Status.IdleRunners))
	scaleSetRunners.WithLabelValues(ns, name, "running").Set(float64(rss.Status.RunningRunners))
	scaleSetMinRunners.WithLabelValues(ns, name).Set(float64(rss.Spec.MinRunners))
	scaleSetMaxRunners.WithLabelValues(ns, name).Set(float64(rss.Spec.MaxRunners))
}

// recordQueue publishes why jobs wait. A reason no job has is 0, not missing.
func recordQueue(rss *actionsv1alpha1.RunnerScaleSet, reasons map[string]int) {
	for _, reason := range queueReasons {
		scaleSetQueuedJobs.WithLabelValues(rss.Namespace, rss.Name, reason).Set(float64(reasons[reason]))
	}
}

func setScaleSetReady(rss *actionsv1alpha1.RunnerScaleSet, ready bool) {
	v := 0.0
	if ready {
		v = 1
	}
	scaleSetReady.WithLabelValues(rss.Namespace, rss.Name).Set(v)
}

// forgetScaleSetMetrics drops every series of a deleted scale set, so it
// doesn't keep reporting its last values.
func forgetScaleSetMetrics(key types.NamespacedName) {
	labels := prometheus.Labels{metricLabelNamespace: key.Namespace, metricLabelScaleSet: key.Name}
	for _, v := range scaleSetVecs {
		v.DeletePartialMatch(labels)
	}
}

// recordRunnerFinished counts an EphemeralRunner reaching a final phase.
func recordRunnerFinished(er *actionsv1alpha1.EphemeralRunner) {
	runnersCompleted.WithLabelValues(er.Namespace, er.Spec.ScaleSetName,
		string(er.Status.Phase), er.Status.Reason).Inc()
}

// recordJobStarted observes the startup and queue times of a runner's job, as
// the runner is seen starting it.
func recordJobStarted(er *actionsv1alpha1.EphemeralRunner, now time.Time) {
	ns, name, assigned := er.Namespace, er.Spec.ScaleSetName, jobAssigned(er)
	runnerStartup.WithLabelValues(ns, name).Observe(now.Sub(assigned).Seconds())

	queued := max(now.Sub(annotatedTime(er, AnnotationJobFirstSeen)), now.Sub(assigned))
	jobQueue.WithLabelValues(ns, name).Observe(queued.Seconds())
}

// expectJobResult creates the series a job will be counted in. Prometheus
// doesn't count a series' first value as an increase, so they have to be there
// before the job ends.
func expectJobResult(namespace, scaleSet, repository string) {
	for _, result := range jobResults {
		jobsCompleted.WithLabelValues(namespace, scaleSet, repository, result)
	}
	jobsRerun.WithLabelValues(namespace, scaleSet, repository)
	jobDuration.WithLabelValues(namespace, scaleSet, repository)
}

// recordJobResult counts the job of a finished runner. job is nil if unknown.
func recordJobResult(er *actionsv1alpha1.EphemeralRunner, result string, job *forgejo.Job) {
	ns, name, repository := er.Namespace, er.Spec.ScaleSetName, er.Spec.JobRepository
	jobsCompleted.WithLabelValues(ns, name, repository, result).Inc()
	if result != forgejo.JobStatusSuccess && result != forgejo.JobStatusFailure {
		return
	}
	if d := job.Duration(); d > 0 {
		jobDuration.WithLabelValues(ns, name, repository).Observe(d.Seconds())
	}
}

// jobTimes is what a scale set remembers about a job.
type jobTimes struct {
	// priority and repository are set anew for each poll.
	priority   int32
	repository string
	firstSeen  time.Time
	// gone is the first poll that no longer listed the job as waiting. Zero
	// while it waits.
	gone time.Time
	// held is when the job's runner was last given up because Forgejo held
	// the job back. Zero if that never happened, or if a run that finished
	// since may have been what the job was held for.
	held time.Time
	// runner is the idle runner that was given the job, if one was.
	runner types.UID
}

// runKey identifies a workflow run.
type runKey struct{ repo, run int64 }

// jobTracker remembers the jobTimes of each scale set's jobs, by handle. It
// lives in memory: after a restart, queue time counts from the first poll, and
// held jobs are found again by trying them.
type jobTracker struct {
	mu   sync.Mutex
	jobs map[types.NamespacedName]map[string]jobTimes
	// runs have active jobs, as of the last poll.
	runs map[types.NamespacedName]map[runKey]bool
	// turns are when a job of a lower priority last got its turn.
	turns map[types.NamespacedName]time.Time
}

// update records the handles waiting now, forgets the ones that stopped
// waiting longer than boundRunnerGrace ago, and returns what is left.
func (t *jobTracker) update(key types.NamespacedName, jobs []forgejo.Job, now time.Time) map[string]jobTimes {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.jobs == nil {
		t.jobs = map[types.NamespacedName]map[string]jobTimes{}
		t.runs = map[types.NamespacedName]map[runKey]bool{}
		t.turns = map[types.NamespacedName]time.Time{}
	}
	cur := make(map[string]jobTimes, len(jobs))
	for handle, times := range t.jobs[key] {
		if times.gone.IsZero() {
			times.gone = now
		}
		if now.Sub(times.gone) < boundRunnerGrace {
			cur[handle] = times
		}
	}
	for _, j := range jobs {
		if j.Status != forgejo.JobStatusWaiting || j.Handle == "" {
			continue
		}
		times, ok := t.jobs[key][j.Handle]
		if !ok {
			times.firstSeen = now
		}
		times.gone = time.Time{}
		cur[j.Handle] = times
	}
	runs := map[runKey]bool{}
	for _, j := range jobs {
		runs[runKey{j.RepoID, j.RunID}] = true
	}
	for run := range t.runs[key] {
		if !runs[run] {
			releaseNext(jobs, cur, run)
		}
	}
	t.jobs[key], t.runs[key] = cur, runs
	return maps.Clone(cur)
}

// releaseNext forgets that a job was held once run, an earlier run of its
// repository, has finished. Of a repository's held jobs that is the oldest one,
// the next in a concurrency group.
func releaseNext(jobs []forgejo.Job, times map[string]jobTimes, run runKey) {
	var next *forgejo.Job
	for i, j := range jobs {
		if j.RepoID == run.repo && j.RunID > run.run && !times[j.Handle].held.IsZero() && (next == nil || j.ID < next.ID) {
			next = &jobs[i]
		}
	}
	if next != nil {
		jt := times[next.Handle]
		jt.held = time.Time{}
		times[next.Handle] = jt
	}
}

// markHeld records that the job's runner was given up because Forgejo holds
// the job back.
func (t *jobTracker) markHeld(key types.NamespacedName, handle string, now time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if times, ok := t.jobs[key][handle]; ok {
		times.held = now
		t.jobs[key][handle] = times
	}
}

// markAssigned records that an idle runner was given the job.
func (t *jobTracker) markAssigned(key types.NamespacedName, handle string, runner types.UID) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if times, ok := t.jobs[key][handle]; ok {
		times.runner = runner
		t.jobs[key][handle] = times
	}
}

func (t *jobTracker) lastTurn(key types.NamespacedName) time.Time {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.turns[key]
}

func (t *jobTracker) markTurn(key types.NamespacedName, now time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.turns[key] = now
}

func (t *jobTracker) forget(key types.NamespacedName) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.jobs, key)
	delete(t.runs, key)
	delete(t.turns, key)
}
