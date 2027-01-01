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
	"slices"
	"strconv"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	actionsv1alpha1 "github.com/duchaineo1/forgejo-runner-operator/api/v1alpha1"
	"github.com/duchaineo1/forgejo-runner-operator/internal/cacheserver"
	"github.com/duchaineo1/forgejo-runner-operator/internal/forgejo"
)

const (
	// RunnerFinalizer makes sure the Forgejo registration is deleted with the
	// EphemeralRunner. Forgejo only removes ephemeral runners that ran a job.
	RunnerFinalizer = "actions.quotesystemx.github.io/runner-registration"

	// ManagedByPrefix starts the description of every runner the operator
	// registers, so orphans can be found and swept.
	ManagedByPrefix = "managed-by=forgejo-runner-operator/"

	// ConditionWaitingForJob is True while an idle runner is ready to be given a
	// job (reasonIdle), and once Forgejo reports a runner that has been given one
	// online without it. The transition time then tells how long Forgejo has been
	// holding that job back.
	ConditionWaitingForJob = "WaitingForJob"
	reasonIdle             = "Idle"

	// ConditionPodStarted is False with the reason while something keeps the
	// pod from starting.
	ConditionPodStarted = "PodStarted"

	// How often a live runner's Forgejo status is refreshed, and that of one
	// with a job: this is how the operator learns that the job was cancelled.
	runnerStatusInterval = 15 * time.Second
	runningCheckInterval = 5 * time.Second

	// How long the pod of a runner that Forgejo has removed gets to stop. The
	// job itself stops within a second or two; after that the runner only
	// retries to send a log Forgejo no longer takes.
	goneRunnerGrace = 10 * time.Second

	defaultPodStartTimeout = 10 * time.Minute

	// conflictRetryDelay is how long the cache gets to catch up.
	conflictRetryDelay = time.Second

	// While a runner has not been seen busy with its job yet, its status is
	// refreshed this often, for up to jobPickupWindow after it got the job: the
	// moment it starts the job is what the startup and queue time metrics
	// measure. The pod is usually up within seconds.
	jobPickupInterval = 2 * time.Second
	jobPickupWindow   = 2 * time.Minute
)

// EphemeralRunnerReconciler registers one ephemeral Forgejo runner per
// EphemeralRunner, runs its pod, and tracks it until the job is done.
type EphemeralRunnerReconciler struct {
	client.Client
	// APIReader reads past the cache.
	APIReader client.Reader
	Scheme    *runtime.Scheme
	Recorder  events.EventRecorder
	// NewForgejoClient defaults to NewForgejoClient.
	NewForgejoClient ForgejoClientFactory
	// CacheKeySecret holds the key of the cache server.
	CacheKeySecret types.NamespacedName
}

// +kubebuilder:rbac:groups=actions.quotesystemx.github.io,resources=ephemeralrunners,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=actions.quotesystemx.github.io,resources=ephemeralrunners/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=actions.quotesystemx.github.io,resources=ephemeralrunners/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

// Reconcile drives an EphemeralRunner through register → pod → job → done.
func (r *EphemeralRunnerReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	result, err := r.reconcile(ctx, req)
	switch {
	case !aboutRunner(err):
	case apierrors.IsConflict(err):
		// The cache was behind. Nothing is wrong, so no error in the log.
		return ctrl.Result{RequeueAfter: conflictRetryDelay}, nil
	case apierrors.IsNotFound(err):
		// Deleted in the meantime.
		return ctrl.Result{}, nil
	}
	return result, err
}

// aboutRunner reports whether err is the API server's answer about an
// EphemeralRunner, not about a pod, Secret or ConfigMap of it.
func aboutRunner(err error) bool {
	var status apierrors.APIStatus
	return errors.As(err, &status) && status.Status().Details != nil &&
		status.Status().Details.Kind == "ephemeralrunners"
}

func (r *EphemeralRunnerReconciler) reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	var er actionsv1alpha1.EphemeralRunner
	if err := r.Get(ctx, req.NamespacedName, &er); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	if !er.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, r.finalize(ctx, &er)
	}
	if controllerutil.AddFinalizer(&er, RunnerFinalizer) {
		if err := r.Update(ctx, &er); err != nil {
			return ctrl.Result{}, err
		}
	}

	switch er.Status.Phase {
	case actionsv1alpha1.EphemeralRunnerSucceeded, actionsv1alpha1.EphemeralRunnerFailed:
		if rerunPending(&er) {
			return r.rerunJob(ctx, &er)
		}
		// Done; the scale set deletes it.
		return ctrl.Result{}, nil
	}

	if err := r.checkLeftovers(ctx, &er); err != nil {
		return ctrl.Result{}, r.fail(ctx, &er, "NameTaken", err, true)
	}

	fc, err := r.forgejoClient(ctx, &er)
	if err != nil {
		return ctrl.Result{}, r.fail(ctx, &er, "ForgejoUnavailable", err, true)
	}
	scope := forgejoScope(er.Spec.Forgejo.Scope)

	uuid, err := r.ensureRegistration(ctx, &er, fc, scope)
	if errors.Is(err, errInvalidConfig) {
		return ctrl.Result{}, r.fail(ctx, &er, "InvalidConfig", err, false)
	}
	if err != nil {
		return ctrl.Result{}, r.fail(ctx, &er, "RegistrationFailed", err, true)
	}

	var pod corev1.Pod
	err = r.getPod(ctx, &er, &pod)
	switch {
	case apierrors.IsNotFound(err) && er.Status.PodName != "":
		// We created it and it is gone before finishing: someone deleted it,
		// or it was evicted and garbage collected.
		return ctrl.Result{}, r.finish(ctx, &er, nil, actionsv1alpha1.EphemeralRunnerFailed,
			"PodDeleted", "the runner pod disappeared before its job finished")
	case apierrors.IsNotFound(err):
		return ctrl.Result{}, r.createPod(ctx, &er, uuid)
	case err != nil:
		return ctrl.Result{}, err
	}

	switch pod.Status.Phase {
	case corev1.PodSucceeded:
		return ctrl.Result{}, r.finish(ctx, &er, &pod, actionsv1alpha1.EphemeralRunnerSucceeded,
			"JobFinished", "the runner exited after its job")
	case corev1.PodFailed:
		return ctrl.Result{}, r.finish(ctx, &er, &pod, actionsv1alpha1.EphemeralRunnerFailed,
			"RunnerFailed", runnerTermination(&pod))
	}

	if runnerTerminated(&pod) != nil {
		// Only the sidecars are still stopping: the pod's phase tells how the
		// runner ended, and its change starts the next reconcile.
		return ctrl.Result{}, nil
	}

	if err := r.passJob(ctx, &er, &pod); err != nil {
		return ctrl.Result{}, err
	}
	if gaveUp, err := r.checkPodStart(ctx, &er, &pod); err != nil || gaveUp {
		return ctrl.Result{}, err
	}

	// The pod is pending or running: ask Forgejo whether a job was assigned.
	runner, err := fc.GetRunner(ctx, scope, er.Status.RunnerID)
	switch {
	case forgejo.IsNotFound(err):
		// Forgejo deletes an ephemeral runner once its job is over. After a
		// cancelled job the runner can no longer learn that and would run
		// the job to its end, so don't wait for the pod to exit. A 404 can
		// also come from a proxy or a scope the token no longer sees: then
		// listing the runners fails too, and the job is left alone.
		if _, err := fc.ListRunners(ctx, scope); err != nil {
			log.Error(err, "checking that Forgejo removed the runner")
			break
		}
		return ctrl.Result{}, r.endRemovedRunner(ctx, &er, &pod)
	case err != nil:
		log.Error(err, "reading runner status from Forgejo")
	case runner.Status == forgejo.RunnerStatusActive && er.Status.Phase != actionsv1alpha1.EphemeralRunnerRunning:
		if err := r.setPhase(ctx, &er, actionsv1alpha1.EphemeralRunnerRunning, "JobAssigned",
			"Forgejo assigned a job to the runner"); err != nil {
			return ctrl.Result{}, err
		}
	case runner.Status == "idle" && er.Status.Phase != actionsv1alpha1.EphemeralRunnerRunning:
		if err := r.setWaiting(ctx, &er, "Online", "the runner is online and asks for its job"); err != nil {
			return ctrl.Result{}, err
		}
	}
	return ctrl.Result{RequeueAfter: statusInterval(&er, time.Now())}, nil
}

// passJob tells the pod of a runner that was started without a job which one to
// run, once it has been given one. Until then it records whether the pod is ready.
func (r *EphemeralRunnerReconciler) passJob(
	ctx context.Context, er *actionsv1alpha1.EphemeralRunner, pod *corev1.Pod,
) error {
	switch {
	case er.Spec.JobHandle == "" && runnerStarted(pod):
		return r.setWaiting(ctx, er, reasonIdle, "the runner is ready and has no job yet")
	case er.Spec.JobHandle == "" || pod.Annotations[AnnotationJobHandle] == er.Spec.JobHandle:
		return nil
	}
	if ready(er) {
		// From now on the condition tells how long Forgejo has kept the job.
		base := client.MergeFrom(er.DeepCopy())
		meta.RemoveStatusCondition(&er.Status.Conditions, ConditionWaitingForJob)
		if err := r.Status().Patch(ctx, er, base); err != nil {
			return err
		}
	}
	base := client.MergeFrom(pod.DeepCopy())
	metav1.SetMetaDataAnnotation(&pod.ObjectMeta, AnnotationJobHandle, er.Spec.JobHandle)
	return client.IgnoreNotFound(r.Patch(ctx, pod, base))
}

// setWaiting sets ConditionWaitingForJob.
func (r *EphemeralRunnerReconciler) setWaiting(
	ctx context.Context, er *actionsv1alpha1.EphemeralRunner, reason, message string,
) error {
	base := client.MergeFrom(er.DeepCopy())
	if !meta.SetStatusCondition(&er.Status.Conditions, metav1.Condition{
		Type: ConditionWaitingForJob, Status: metav1.ConditionTrue, Reason: reason, Message: message,
		ObservedGeneration: er.Generation,
	}) {
		return nil
	}
	return r.Status().Patch(ctx, er, base)
}

// statusInterval is how long to wait before refreshing a live runner's
// Forgejo status.
func statusInterval(er *actionsv1alpha1.EphemeralRunner, now time.Time) time.Duration {
	if er.Status.Phase == actionsv1alpha1.EphemeralRunnerRunning {
		return runningCheckInterval
	}
	if er.Spec.JobHandle != "" && now.Sub(jobAssigned(er)) < jobPickupWindow {
		return jobPickupInterval
	}
	return runnerStatusInterval
}

// endRemovedRunner finishes a runner that Forgejo has removed and stops its pod.
func (r *EphemeralRunnerReconciler) endRemovedRunner(
	ctx context.Context, er *actionsv1alpha1.EphemeralRunner, pod *corev1.Pod,
) error {
	if err := r.finish(ctx, er, pod, actionsv1alpha1.EphemeralRunnerSucceeded,
		"RunnerGone", "Forgejo removed the runner: its job finished or was cancelled"); err != nil {
		return err
	}
	if er.Spec.Template.Spec.TerminationGracePeriodSeconds != nil {
		return nil // The user's choice stands; the pod goes with the runner.
	}
	return client.IgnoreNotFound(r.Delete(ctx, pod, client.GracePeriodSeconds(int64(goneRunnerGrace.Seconds()))))
}

// checkPodStart records what keeps a pending pod from starting, and gives the
// runner up after podStartTimeout, so that it doesn't hold its slot forever.
func (r *EphemeralRunnerReconciler) checkPodStart(
	ctx context.Context, er *actionsv1alpha1.EphemeralRunner, pod *corev1.Pod,
) (gaveUp bool, err error) {
	reason, message := "", ""
	// A pod is pending as long as any container has not started, also when the
	// runner has: the user's own containers don't end its job.
	if pod.Status.Phase == corev1.PodPending && !runnerStarted(pod) {
		reason, message = podStartProblem(pod)
		timeout := er.Spec.PodStartTimeout.Duration
		if timeout <= 0 {
			timeout = defaultPodStartTimeout
		}
		if time.Since(pod.CreationTimestamp.Time) >= timeout {
			// Not if it has started since: it may have a job by now.
			if err := r.Delete(ctx, pod, client.Preconditions{
				UID: &pod.UID, ResourceVersion: &pod.ResourceVersion,
			}); client.IgnoreNotFound(err) != nil {
				return false, err
			}
			if reason == "" {
				reason, message = "Pending", "the kubelet reports no reason"
			}
			return true, r.finish(ctx, er, pod, actionsv1alpha1.EphemeralRunnerFailed, "PodNotStarted",
				fmt.Sprintf("the runner pod did not start within %s: %s: %s", timeout, reason, message))
		}
	}

	base := client.MergeFrom(er.DeepCopy())
	if reason == "" {
		if !meta.RemoveStatusCondition(&er.Status.Conditions, ConditionPodStarted) {
			return false, nil
		}
		return false, client.IgnoreNotFound(r.Status().Patch(ctx, er, base))
	}
	isNew := meta.FindStatusCondition(er.Status.Conditions, ConditionPodStarted) == nil
	if !meta.SetStatusCondition(&er.Status.Conditions, metav1.Condition{
		Type: ConditionPodStarted, Status: metav1.ConditionFalse, Reason: reason, Message: message,
		ObservedGeneration: er.Generation,
	}) {
		return false, nil
	}
	if err := r.Status().Patch(ctx, er, base); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	if isNew {
		r.event(er, corev1.EventTypeWarning, reason, "the runner pod can't start: %s", message)
	}
	return false, nil
}

// podStartProblem returns why a pending pod can't start, empty while it is just
// starting. The kubelet reports a missing volume only as an event of the pod.
func podStartProblem(pod *corev1.Pod) (reason, message string) {
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse && c.Reason != "" {
			return c.Reason, c.Message
		}
	}
	for _, cs := range slices.Concat(pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses) {
		w := cs.State.Waiting
		if w == nil || w.Reason == "" || w.Reason == "ContainerCreating" || w.Reason == "PodInitializing" {
			continue
		}
		return w.Reason, "container " + cs.Name + ": " + w.Message
	}
	return "", ""
}

// checkLeftovers returns an error while the Secret or pod of a deleted runner
// with the same name (an earlier try at the same job) is still there. Kubernetes
// removes them a moment after the runner; taking them over would give the new
// runner a dead registration and a finished pod.
func (r *EphemeralRunnerReconciler) checkLeftovers(ctx context.Context, er *actionsv1alpha1.EphemeralRunner) error {
	if er.Status.PodName != "" {
		return nil
	}
	for _, obj := range []client.Object{&corev1.Secret{}, &corev1.Pod{}} {
		err := r.Get(ctx, client.ObjectKeyFromObject(er), obj)
		if client.IgnoreNotFound(err) != nil {
			return err
		}
		if err == nil && !metav1.IsControlledBy(obj, er) {
			return fmt.Errorf("%T %s of something else still exists", obj, er.Name)
		}
	}
	return nil
}

// runnerDescription marks a runner in Forgejo as registered for a scale set.
func runnerDescription(namespace, scaleSet string) string {
	return ManagedByPrefix + namespace + "/" + scaleSet
}

// ensureRegistration registers the runner once and returns its uuid. The
// credentials Secret is written before the status, and status is rebuilt
// from it, so a crash in between does not register a second runner.
func (r *EphemeralRunnerReconciler) ensureRegistration(
	ctx context.Context, er *actionsv1alpha1.EphemeralRunner, fc *forgejo.Client, scope forgejo.Scope,
) (string, error) {
	if er.Status.RunnerID != 0 {
		return er.Status.RunnerUUID, nil
	}

	var secret corev1.Secret
	err := r.Get(ctx, client.ObjectKeyFromObject(er), &secret)
	switch {
	case err == nil:
		id, perr := strconv.ParseInt(string(secret.Data[SecretKeyRunnerID]), 10, 64)
		if perr != nil {
			return "", fmt.Errorf("credentials Secret has a bad %s: %w", SecretKeyRunnerID, perr)
		}
		return string(secret.Data[SecretKeyUUID]), r.recordRegistration(ctx, er, id, string(secret.Data[SecretKeyUUID]))
	case !apierrors.IsNotFound(err):
		return "", err
	}

	// Before registering: a config that can't be built must not leave a
	// registration behind.
	config, cacheSecret, err := r.runnerFiles(ctx, er)
	if err != nil {
		return "", err
	}

	description := runnerDescription(er.Namespace, er.Spec.ScaleSetName)
	reg, err := fc.RegisterRunner(ctx, scope, er.Name, description, true)
	if err != nil {
		return "", err
	}
	secret = corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      er.Name,
			Namespace: er.Namespace,
			Labels: map[string]string{
				LabelScaleSet:        er.Spec.ScaleSetName,
				LabelEphemeralRunner: er.Name,
			},
		},
		Type: corev1.SecretTypeOpaque,
		Data: map[string][]byte{
			SecretKeyToken:    []byte(reg.Token),
			SecretKeyUUID:     []byte(reg.UUID),
			SecretKeyRunnerID: []byte(strconv.FormatInt(reg.ID, 10)),
			SecretKeyConfig:   []byte(config),
		},
	}
	if cacheSecret != nil {
		secret.Data[SecretKeyCacheSecret] = cacheSecret
	}
	if err := controllerutil.SetControllerReference(er, &secret, r.Scheme); err != nil {
		return "", err
	}
	if err := r.Create(ctx, &secret); err != nil {
		// Don't leave a registration nobody knows about.
		if derr := fc.DeleteRunner(ctx, scope, reg.ID); derr != nil {
			logf.FromContext(ctx).Error(derr, "deleting runner after failing to store its credentials", "runnerId", reg.ID)
		}
		return "", fmt.Errorf("storing runner credentials: %w", err)
	}
	r.event(er, corev1.EventTypeNormal, "Registered", "Registered runner %d in Forgejo", reg.ID)
	return reg.UUID, r.recordRegistration(ctx, er, reg.ID, reg.UUID)
}

// runnerFiles returns the runner's config file and, when it uses the cache
// server, the secret it signs cache requests with.
func (r *EphemeralRunnerReconciler) runnerFiles(
	ctx context.Context, er *actionsv1alpha1.EphemeralRunner,
) (string, []byte, error) {
	config, err := runnerConfig(er)
	if err != nil || er.Spec.Cache == nil {
		return config, nil, err
	}
	key, err := EnsureCacheKey(ctx, r.Client, r.CacheKeySecret)
	if err != nil {
		return "", nil, err
	}
	return config, []byte(cacheserver.TenantSecret(key, cacheTenant(er))), nil
}

func (r *EphemeralRunnerReconciler) recordRegistration(
	ctx context.Context, er *actionsv1alpha1.EphemeralRunner, id int64, uuid string,
) error {
	er.Status.RunnerID = id
	er.Status.RunnerUUID = uuid
	er.Status.RunnerName = er.Name
	er.Status.Phase = actionsv1alpha1.EphemeralRunnerRegistered
	er.Status.Reason = "Registered"
	er.Status.Message = "registered in Forgejo"
	meta.RemoveStatusCondition(&er.Status.Conditions, "Degraded")
	return r.Status().Update(ctx, er)
}

// getPod reads the runner's pod. The cache may not have a new pod yet, so only
// the API server can say that a pod we created is gone.
func (r *EphemeralRunnerReconciler) getPod(
	ctx context.Context, er *actionsv1alpha1.EphemeralRunner, pod *corev1.Pod,
) error {
	err := r.Get(ctx, client.ObjectKeyFromObject(er), pod)
	if apierrors.IsNotFound(err) && er.Status.PodName != "" {
		return r.APIReader.Get(ctx, client.ObjectKeyFromObject(er), pod)
	}
	return err
}

func (r *EphemeralRunnerReconciler) createPod(ctx context.Context, er *actionsv1alpha1.EphemeralRunner, uuid string) error {
	pod := buildRunnerPod(er, uuid)
	if err := controllerutil.SetControllerReference(er, pod, r.Scheme); err != nil {
		return err
	}
	if err := r.Create(ctx, pod); err != nil && !apierrors.IsAlreadyExists(err) {
		er.Status.Failures++
		_ = r.Status().Update(ctx, er)
		return fmt.Errorf("creating runner pod: %w", err)
	}
	er.Status.PodName = pod.Name
	return r.Status().Update(ctx, er)
}

// finalize deletes the Forgejo registration, then lets the object go.
func (r *EphemeralRunnerReconciler) finalize(ctx context.Context, er *actionsv1alpha1.EphemeralRunner) error {
	if !controllerutil.ContainsFinalizer(er, RunnerFinalizer) {
		return nil
	}
	if er.Status.RunnerID != 0 {
		fc, err := r.forgejoClient(ctx, er)
		switch {
		case apierrors.IsNotFound(err):
			// The token Secret is gone (namespace teardown): nothing left to
			// delete with. The scale set's orphan sweep is the safety net.
			logf.FromContext(ctx).Info("token Secret gone; leaving the Forgejo runner to the orphan sweep",
				"runnerId", er.Status.RunnerID)
		case err != nil:
			return err
		default:
			if err := fc.DeleteRunner(ctx, forgejoScope(er.Spec.Forgejo.Scope), er.Status.RunnerID); err != nil {
				return fmt.Errorf("deleting Forgejo runner %d: %w", er.Status.RunnerID, err)
			}
		}
	}
	controllerutil.RemoveFinalizer(er, RunnerFinalizer)
	return r.Update(ctx, er)
}

// fail records err on the status. With retry, the phase is kept and err is
// returned for backoff; without, the runner moves to Failed.
func (r *EphemeralRunnerReconciler) fail(
	ctx context.Context, er *actionsv1alpha1.EphemeralRunner, reason string, err error, retry bool,
) error {
	meta.SetStatusCondition(&er.Status.Conditions, metav1.Condition{
		Type: "Degraded", Status: metav1.ConditionTrue, Reason: reason, Message: err.Error(),
		ObservedGeneration: er.Generation,
	})
	if er.Status.Phase == "" {
		er.Status.Phase = actionsv1alpha1.EphemeralRunnerPending
	}
	if !retry {
		er.Status.Phase = actionsv1alpha1.EphemeralRunnerFailed
	}
	er.Status.Reason = reason
	er.Status.Message = err.Error()
	if uerr := r.Status().Update(ctx, er); uerr != nil {
		return uerr
	}
	if !retry {
		recordRunnerFinished(er)
	}
	r.event(er, corev1.EventTypeWarning, reason, "%s", err.Error())
	if retry {
		return err
	}
	return nil
}

// finish records how the runner and its job ended. pod is nil if it is gone.
func (r *EphemeralRunnerReconciler) finish(
	ctx context.Context, er *actionsv1alpha1.EphemeralRunner, pod *corev1.Pod,
	phase actionsv1alpha1.EphemeralRunnerPhase, reason, message string,
) error {
	wasRunning := er.Status.Phase == actionsv1alpha1.EphemeralRunnerRunning
	failed := phase == actionsv1alpha1.EphemeralRunnerFailed
	lost := runnerLost(pod, failed)
	if lost && wasRunning && er.Spec.JobHandle != "" && er.Spec.RerunLostJobs > 0 {
		setRerunCondition(er, metav1.ConditionFalse, reasonRerunPending, "the runner was lost in the middle of its job")
	}
	if err := r.setPhase(ctx, er, phase, reason, message); err != nil {
		return err
	}
	if er.Spec.JobHandle != "" && (wasRunning || !failed) {
		r.recordJobFinished(ctx, er, lost, wasRunning)
	}
	return nil
}

func (r *EphemeralRunnerReconciler) setPhase(
	ctx context.Context, er *actionsv1alpha1.EphemeralRunner, phase actionsv1alpha1.EphemeralRunnerPhase,
	reason, message string,
) error {
	er.Status.Phase = phase
	er.Status.Reason = reason
	er.Status.Message = message
	if err := r.Status().Update(ctx, er); err != nil {
		return err
	}
	switch phase {
	case actionsv1alpha1.EphemeralRunnerRunning:
		recordJobStarted(er, time.Now())
	case actionsv1alpha1.EphemeralRunnerSucceeded, actionsv1alpha1.EphemeralRunnerFailed:
		recordRunnerFinished(er)
	}
	eventType := corev1.EventTypeNormal
	if phase == actionsv1alpha1.EphemeralRunnerFailed {
		eventType = corev1.EventTypeWarning
	}
	r.event(er, eventType, reason, "%s", message)
	return nil
}

func (r *EphemeralRunnerReconciler) forgejoClient(
	ctx context.Context, er *actionsv1alpha1.EphemeralRunner,
) (*forgejo.Client, error) {
	factory := r.NewForgejoClient
	if factory == nil {
		factory = NewForgejoClient
	}
	return factory(ctx, r.Client, er.Namespace, er.Spec.Forgejo)
}

func (r *EphemeralRunnerReconciler) event(obj runtime.Object, eventType, reason, format string, args ...any) {
	if r.Recorder != nil {
		r.Recorder.Eventf(obj, nil, eventType, reason, reason, format, args...)
	}
}

func runnerStarted(pod *corev1.Pod) bool {
	return slices.ContainsFunc(pod.Status.ContainerStatuses, func(cs corev1.ContainerStatus) bool {
		return cs.Name == RunnerContainerName && cs.State.Running != nil
	})
}

// runnerTerminated returns how the runner container ended, nil if it has not.
func runnerTerminated(pod *corev1.Pod) *corev1.ContainerStateTerminated {
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name == RunnerContainerName {
			return cs.State.Terminated
		}
	}
	return nil
}

// runnerTermination describes why the runner container ended.
func runnerTermination(pod *corev1.Pod) string {
	if t := runnerTerminated(pod); t != nil {
		return fmt.Sprintf("runner exited with code %d (%s) %s", t.ExitCode, t.Reason, t.Message)
	}
	if pod.Status.Message != "" {
		return pod.Status.Message
	}
	return "the runner pod failed"
}

// SetupWithManager sets up the controller with the Manager.
func (r *EphemeralRunnerReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&actionsv1alpha1.EphemeralRunner{}).
		Owns(&corev1.Pod{}).
		Owns(&corev1.Secret{}).
		Named("ephemeralrunner").
		WithOptions(concurrently).
		Complete(r)
}

// recordJobFinished counts the job of a runner that is done. The runner doesn't
// know how its job ended, so Forgejo is asked, once.
func (r *EphemeralRunnerReconciler) recordJobFinished(
	ctx context.Context, er *actionsv1alpha1.EphemeralRunner, lost, wasRunning bool,
) {
	job, err := r.readJob(ctx, er)
	if err != nil {
		logf.FromContext(ctx).V(1).Info("the job's result is unknown", "jobId", er.Spec.JobID, "cause", err.Error())
	}
	if result := jobResult(job, lost, wasRunning); result != "" {
		recordJobResult(er, result, job)
	}
}

// readJob returns the runner's job, or nil if it is on another attempt already.
func (r *EphemeralRunnerReconciler) readJob(
	ctx context.Context, er *actionsv1alpha1.EphemeralRunner,
) (*forgejo.Job, error) {
	if er.Spec.JobRepository == "" {
		return nil, errors.New("this Forgejo doesn't tell the job's repository")
	}
	fc, err := r.forgejoClient(ctx, er)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, runReadTimeout)
	defer cancel()
	job, err := fc.GetJob(ctx, er.Spec.JobRepository, er.Spec.JobID)
	if err != nil || job.Handle != er.Spec.JobHandle {
		return nil, err
	}
	return job, nil
}

// jobResult returns how the job of a finished runner ended, or "" if the runner
// never had it. job is nil if Forgejo didn't tell.
func jobResult(job *forgejo.Job, lost, wasRunning bool) string {
	switch {
	case job == nil:
		return jobResultUnknown
	case !wasRunning && (job.Status == forgejo.JobStatusWaiting || job.Status == forgejo.JobStatusBlocked):
		return ""
	case job.Status == forgejo.JobStatusSuccess, job.Status == forgejo.JobStatusCancelled:
		return job.Status
	case lost:
		// A runner whose pod is being stopped still reports a failure.
		return jobResultLost
	case job.Status == forgejo.JobStatusFailure:
		return job.Status
	}
	return jobResultUnknown
}
