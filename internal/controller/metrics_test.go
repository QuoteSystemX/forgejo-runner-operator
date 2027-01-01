package controller

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	actionsv1alpha1 "github.com/duchaineo1/forgejo-runner-operator/api/v1alpha1"
	"github.com/duchaineo1/forgejo-runner-operator/internal/forgejo"
)

func TestJobTracker(t *testing.T) {
	var tr jobTracker
	key := types.NamespacedName{Namespace: "ns", Name: "set"}
	t0 := planNow
	t1 := t0.Add(time.Minute)

	seen := tr.update(key, []forgejo.Job{waitingJob(1, "a"), waitingJob(2, "b")}, t0)
	if !seen["a"].firstSeen.Equal(t0) || !seen["b"].firstSeen.Equal(t0) {
		t.Fatalf("first poll: %v", seen)
	}

	// "a" keeps its first-seen time, "b" has just gone, "c" is new; a running job
	// is not waiting.
	running := forgejo.Job{ID: 4, Handle: "d", Status: "running"}
	seen = tr.update(key, []forgejo.Job{waitingJob(1, "a"), waitingJob(3, "c"), running}, t1)
	if len(seen) != 3 || !seen["a"].firstSeen.Equal(t0) || !seen["b"].gone.Equal(t1) || !seen["c"].firstSeen.Equal(t1) {
		t.Fatalf("second poll: %v", seen)
	}

	// A job that comes back after going away for long counts from its return.
	t1 = t1.Add(boundRunnerGrace)
	if seen = tr.update(key, nil, t1); len(seen) != 2 {
		t.Fatalf("b is still known: %v", seen)
	}
	seen = tr.update(key, []forgejo.Job{waitingJob(2, "b")}, t1)
	if !seen["b"].firstSeen.Equal(t1) {
		t.Fatalf("third poll: %v", seen)
	}

	// A job that has just stopped waiting is remembered, with when it was held.
	tr.markHeld(key, "b", t1)
	t2 := t1.Add(time.Second)
	seen = tr.update(key, nil, t2)
	if want := (jobTimes{firstSeen: t1, gone: t2, held: t1}); seen["b"] != want {
		t.Fatalf("fourth poll: %v, want %v", seen["b"], want)
	}

	tr.forget(key)
	if _, ok := tr.jobs[key]; ok {
		t.Fatal("forget kept the scale set")
	}
}

func TestJobTrackerReleasesTheNextHeldJobWhenARunFinishes(t *testing.T) {
	inRun := func(repo, run int64, handle string) forgejo.Job {
		j := waitingJob(run*10, handle)
		j.RepoID, j.RunID = repo, run
		return j
	}
	key := types.NamespacedName{Namespace: "ns", Name: "set"}
	held := []forgejo.Job{inRun(1, 5, "b"), inRun(1, 4, "a"), inRun(2, 6, "other")}
	held[2].ID = 1
	for _, tc := range []struct {
		name     string
		finished forgejo.Job
		want     map[string]bool
	}{
		{"an earlier run", inRun(1, 3, "x"), map[string]bool{"a": false, "b": true, "other": true}},
		{"a later run", inRun(1, 7, "x"), map[string]bool{"a": true, "b": true, "other": true}},
	} {
		var tr jobTracker
		tr.update(key, append([]forgejo.Job{tc.finished}, held...), planNow)
		for _, j := range held {
			tr.markHeld(key, j.Handle, planNow)
		}
		times := tr.update(key, held, planNow)
		for handle, want := range tc.want {
			if got := !times[handle].held.IsZero(); got != want {
				t.Errorf("%s: %s held = %v, want %v", tc.name, handle, got, want)
			}
		}
	}
}

func TestRecordJobStarted(t *testing.T) {
	const ns = "metrics-job-started"
	created := planNow
	er := &actionsv1alpha1.EphemeralRunner{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: ns, CreationTimestamp: metav1.Time{Time: created},
			Annotations: map[string]string{
				AnnotationJobFirstSeen: created.Add(-2 * time.Minute).Format(time.RFC3339),
			},
		},
		Spec: actionsv1alpha1.EphemeralRunnerSpec{ScaleSetName: "set", JobHandle: "h"},
	}
	recordJobStarted(er, created.Add(30*time.Second))

	// An idle runner is not observed.
	idle := er.DeepCopy()
	idle.Spec.JobHandle = ""
	recordJobStarted(idle, created.Add(time.Hour))

	// Without the annotation, queue time counts from creation.
	bare := er.DeepCopy()
	bare.Annotations = nil
	recordJobStarted(bare, created.Add(10*time.Second))

	startup := histogram(t, runnerStartup.WithLabelValues(ns, "set"))
	if startup.count != 2 || startup.sum != 40 {
		t.Fatalf("startup = %+v, want 2 samples summing to 40s", startup)
	}
	queue := histogram(t, jobQueue.WithLabelValues(ns, "set"))
	if queue.count != 2 || queue.sum != 150+10 {
		t.Fatalf("queue = %+v, want 2 samples summing to 160s", queue)
	}
}

func TestRecordRunnerFinished(t *testing.T) {
	const ns = "metrics-finished"
	er := &actionsv1alpha1.EphemeralRunner{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns},
		Spec:       actionsv1alpha1.EphemeralRunnerSpec{ScaleSetName: "set"},
		Status: actionsv1alpha1.EphemeralRunnerStatus{
			Phase: actionsv1alpha1.EphemeralRunnerFailed, Reason: "RunnerFailed",
		},
	}
	recordRunnerFinished(er)
	recordRunnerFinished(er)
	if v := testutil.ToFloat64(runnersCompleted.WithLabelValues(ns, "set", "Failed", "RunnerFailed")); v != 2 {
		t.Fatalf("runners_completed_total = %v, want 2", v)
	}

	forgetScaleSetMetrics(types.NamespacedName{Namespace: ns, Name: "set"})
	if v := testutil.ToFloat64(runnersCompleted.WithLabelValues(ns, "set", "Failed", "RunnerFailed")); v != 0 {
		t.Fatalf("after forgetting the set: %v, want 0", v)
	}
}

func TestJobResult(t *testing.T) {
	const succeeded, failed = actionsv1alpha1.EphemeralRunnerSucceeded, actionsv1alpha1.EphemeralRunnerFailed
	for _, tc := range []struct {
		name       string
		phase      actionsv1alpha1.EphemeralRunnerPhase
		status     string // of the job, "" if it can't be read
		wasRunning bool
		want       string
	}{
		{"passed", succeeded, "success", true, "success"},
		{"over before the runner was seen busy", succeeded, "failure", false, "failure"},
		{"cancelled", succeeded, "cancelled", true, "cancelled"},
		{"result can't be read", succeeded, "", true, jobResultUnknown},
		{"runner died in the job", failed, "running", true, jobResultLost},
		{"runner was stopped in the job", failed, "failure", true, jobResultLost},
		{"runner died after the job", failed, "success", true, "success"},
		{"runner never had the job", failed, "waiting", false, ""},
		{"someone else ran the job", failed, "success", false, ""},
		{"pod never started, result can't be read", failed, "", false, ""},
	} {
		er := &actionsv1alpha1.EphemeralRunner{Status: actionsv1alpha1.EphemeralRunnerStatus{Phase: tc.phase}}
		var job *forgejo.Job
		if tc.status != "" {
			job = &forgejo.Job{Status: tc.status}
		}
		if got := jobResult(er, job, tc.wasRunning); got != tc.want {
			t.Errorf("%s: %q, want %q", tc.name, got, tc.want)
		}
	}
}

func TestObserveForgejoRequest(t *testing.T) {
	before := testutil.ToFloat64(forgejoRequests.WithLabelValues("metrics_test_op", "error"))
	observeForgejoRequest("metrics_test_op", 0, time.Second)
	observeForgejoRequest("metrics_test_op", 404, time.Second)
	if v := testutil.ToFloat64(forgejoRequests.WithLabelValues("metrics_test_op", "error")); v != before+1 {
		t.Fatalf("error count = %v", v)
	}
	if v := testutil.ToFloat64(forgejoRequests.WithLabelValues("metrics_test_op", "404")); v != 1 {
		t.Fatalf("404 count = %v", v)
	}
}

type histogramValue struct {
	count uint64
	sum   float64
}

func histogram(t *testing.T, o prometheus.Observer) histogramValue {
	t.Helper()
	var m dto.Metric
	if err := o.(prometheus.Metric).Write(&m); err != nil {
		t.Fatal(err)
	}
	h := m.GetHistogram()
	return histogramValue{count: h.GetSampleCount(), sum: h.GetSampleSum()}
}

func TestStatusInterval(t *testing.T) {
	created := planNow
	er := &actionsv1alpha1.EphemeralRunner{
		ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.Time{Time: created}},
		Spec:       actionsv1alpha1.EphemeralRunnerSpec{JobHandle: "h"},
		Status:     actionsv1alpha1.EphemeralRunnerStatus{Phase: actionsv1alpha1.EphemeralRunnerRegistered},
	}
	idle := er.DeepCopy()
	idle.Spec.JobHandle = ""
	idleOnline := idle.DeepCopy()
	meta.SetStatusCondition(&idleOnline.Status.Conditions, metav1.Condition{
		Type: ConditionWaitingForJob, Status: metav1.ConditionTrue,
	})
	boundOnline := idleOnline.DeepCopy()
	boundOnline.Spec.JobHandle = er.Spec.JobHandle
	running := er.DeepCopy()
	running.Status.Phase = actionsv1alpha1.EphemeralRunnerRunning

	for _, tc := range []struct {
		name string
		er   *actionsv1alpha1.EphemeralRunner
		age  time.Duration
		want time.Duration
	}{
		{"bound, waiting for its job", er, 5 * time.Second, jobPickupInterval},
		{"bound, online without its job", boundOnline, 5 * time.Second, jobPickupInterval},
		{"bound, past the pickup window", er, jobPickupWindow, runnerStatusInterval},
		{"bound, already running", running, 5 * time.Second, runningCheckInterval},
		{"idle, starting", idle, 5 * time.Second, jobPickupInterval},
		{"idle, online", idleOnline, 5 * time.Second, runnerStatusInterval},
	} {
		if got := statusInterval(tc.er, created.Add(tc.age)); got != tc.want {
			t.Errorf("%s: statusInterval = %v, want %v", tc.name, got, tc.want)
		}
	}
}
