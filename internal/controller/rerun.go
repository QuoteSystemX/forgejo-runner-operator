package controller

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	actionsv1alpha1 "github.com/duchaineo1/forgejo-runner-operator/api/v1alpha1"
	"github.com/duchaineo1/forgejo-runner-operator/internal/forgejo"
)

const (
	// ConditionJobRerun of an EphemeralRunner whose runner was lost in the
	// middle of its job tells whether the job was started again.
	ConditionJobRerun = "JobRerun"

	// reasonRerunPending is the only reason of ConditionJobRerun that isn't final.
	reasonRerunPending = "Pending"

	rerunRetryInterval = 10 * time.Second
	// rerunTimeout is longer than the 10 minutes after which Forgejo itself
	// fails the job of a runner it no longer hears from.
	rerunTimeout = 20 * time.Minute
)

// takenAway returns when somebody or Kubernetes began to remove the pod, or nil.
func takenAway(pod *corev1.Pod) *time.Time {
	var since *time.Time
	if !pod.DeletionTimestamp.IsZero() {
		// It is when the grace period ends.
		since = ptr.To(pod.DeletionTimestamp.Add(
			-time.Duration(ptr.Deref(pod.DeletionGracePeriodSeconds, 0)) * time.Second))
	}
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.DisruptionTarget && c.Status == corev1.ConditionTrue &&
			(since == nil || c.LastTransitionTime.Time.Before(*since)) {
			return &c.LastTransitionTime.Time
		}
	}
	if since == nil && pod.Status.Reason == "Evicted" {
		// For using too much local storage: nothing tells when.
		return &time.Time{}
	}
	return since
}

// runnerLost reports whether a runner that failed, or whose pod was taken away,
// had not finished its job by then. pod is nil if it is gone.
func runnerLost(pod *corev1.Pod, failed bool) bool {
	if pod == nil {
		return true
	}
	since := takenAway(pod)
	if t := runnerTerminated(pod); t != nil && t.ExitCode == 0 {
		// It also exits with 0 when it is stopped in the middle of a job.
		return since != nil && !t.FinishedAt.Time.Before(*since)
	}
	return failed || since != nil
}

func rerunPending(er *actionsv1alpha1.EphemeralRunner) bool {
	c := meta.FindStatusCondition(er.Status.Conditions, ConditionJobRerun)
	return c != nil && c.Reason == reasonRerunPending
}

func setRerunCondition(
	er *actionsv1alpha1.EphemeralRunner, status metav1.ConditionStatus, reason, message string,
) {
	meta.SetStatusCondition(&er.Status.Conditions, metav1.Condition{
		Type: ConditionJobRerun, Status: status, Reason: reason, Message: message, ObservedGeneration: er.Generation,
	})
}

// rerunJob starts the job of a lost runner again. Forgejo does that only once
// the job has ended, and a lost runner can't report that anymore, so this does.
func (r *EphemeralRunnerReconciler) rerunJob(
	ctx context.Context, er *actionsv1alpha1.EphemeralRunner,
) (ctrl.Result, error) {
	job, err := r.readJob(ctx, er)
	switch {
	case er.Spec.JobRepository == "":
		return ctrl.Result{}, r.endRerun(ctx, er, "NotFound", err.Error())
	case err != nil:
		return r.retryRerun(ctx, er, err)
	case job == nil:
		return ctrl.Result{}, r.endRerun(ctx, er, "NewAttempt", "the job was started again already")
	case job.Status == forgejo.JobStatusSuccess, job.Status == forgejo.JobStatusCancelled:
		return ctrl.Result{}, r.endRerun(ctx, er, "NotNeeded", "the job ended as "+job.Status)
	case job.Status == forgejo.JobStatusFailure && job.Attempt > int64(er.Spec.RerunLostJobs):
		return ctrl.Result{}, r.endRerun(ctx, er, "LimitReached", fmt.Sprintf("this was attempt %d of the job", job.Attempt))
	}

	fc, err := r.forgejoClient(ctx, er)
	if err != nil {
		return r.retryRerun(ctx, er, err)
	}
	if job.Status != forgejo.JobStatusFailure {
		return r.retryRerun(ctx, er, r.failJob(ctx, er, fc, job))
	}
	callCtx, cancel := context.WithTimeout(ctx, runReadTimeout)
	defer cancel()
	if err := fc.RerunJob(callCtx, er.Spec.JobRepository, job.ID); err != nil {
		return r.retryRerun(ctx, er, err)
	}
	setRerunCondition(er, metav1.ConditionTrue, "Started", fmt.Sprintf("started attempt %d of the job", job.Attempt+1))
	jobsRerun.WithLabelValues(er.Namespace, er.Spec.ScaleSetName, er.Spec.JobRepository).Inc()
	r.event(er, corev1.EventTypeNormal, "JobRerun", "Started job %d of %s again, attempt %d",
		job.ID, er.Spec.JobRepository, job.Attempt+1)
	return ctrl.Result{}, r.Status().Update(ctx, er)
}

// failJob ends the job in the name of its runner. Without it, Forgejo waits 10
// minutes for the runner to come back.
func (r *EphemeralRunnerReconciler) failJob(
	ctx context.Context, er *actionsv1alpha1.EphemeralRunner, fc *forgejo.Client, job *forgejo.Job,
) error {
	var secret corev1.Secret
	if err := r.Get(ctx, client.ObjectKeyFromObject(er), &secret); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, runReadTimeout)
	defer cancel()
	return fc.FailTask(ctx, &forgejo.Registration{
		UUID: string(secret.Data[SecretKeyUUID]), Token: string(secret.Data[SecretKeyToken]),
	}, job.TaskID, time.Now())
}

// retryRerun tries again later, unless it has no chance. err may be nil.
func (r *EphemeralRunnerReconciler) retryRerun(
	ctx context.Context, er *actionsv1alpha1.EphemeralRunner, err error,
) (ctrl.Result, error) {
	c := meta.FindStatusCondition(er.Status.Conditions, ConditionJobRerun)
	message := "the job has not ended in Forgejo"
	if err != nil {
		message = err.Error()
	}
	switch {
	case forgejo.IsForbidden(err):
		return ctrl.Result{}, r.endRerun(ctx, er, "Forbidden", message)
	case forgejo.IsNotFound(err):
		return ctrl.Result{}, r.endRerun(ctx, er, "NotFound", message)
	case time.Since(c.LastTransitionTime.Time) > rerunTimeout:
		return ctrl.Result{}, r.endRerun(ctx, er, "GaveUp", message)
	case err == nil:
		return ctrl.Result{RequeueAfter: conflictRetryDelay}, nil
	}
	return ctrl.Result{RequeueAfter: rerunRetryInterval}, nil
}

// endRerun records why the job is not started again.
func (r *EphemeralRunnerReconciler) endRerun(
	ctx context.Context, er *actionsv1alpha1.EphemeralRunner, reason, message string,
) error {
	setRerunCondition(er, metav1.ConditionFalse, reason, message)
	if err := r.Status().Update(ctx, er); err != nil {
		return err
	}
	r.event(er, corev1.EventTypeWarning, reason, "Job %d is not started again: %s", er.Spec.JobID, message)
	return nil
}
