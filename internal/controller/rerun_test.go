package controller

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

func TestRunnerLost(t *testing.T) {
	removed := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	pod := func(deleted, evicted bool, exitCode int32, finished time.Duration) *corev1.Pod {
		p := &corev1.Pod{}
		p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: RunnerContainerName}}
		if finished != 0 {
			p.Status.ContainerStatuses[0].State.Terminated = &corev1.ContainerStateTerminated{
				ExitCode: exitCode, FinishedAt: metav1.NewTime(removed.Add(finished)),
			}
		}
		if deleted {
			p.DeletionTimestamp = ptr.To(metav1.NewTime(removed.Add(30 * time.Second)))
			p.DeletionGracePeriodSeconds = ptr.To(int64(30))
		}
		if evicted {
			p.Status.Conditions = []corev1.PodCondition{{
				Type: corev1.DisruptionTarget, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(removed),
			}}
		}
		return p
	}
	overStorage := pod(false, false, 0, time.Second)
	overStorage.Status.Reason = "Evicted"
	deletedLater := pod(true, true, 0, 5*time.Second)
	deletedLater.DeletionTimestamp = ptr.To(metav1.NewTime(removed.Add(time.Minute)))
	for name, tc := range map[string]struct {
		pod          *corev1.Pod
		failed, want bool
	}{
		"gone":                               {nil, true, true},
		"crashed":                            {pod(false, false, 137, time.Second), true, true},
		"failed before it reported":          {pod(false, false, 0, 0), true, true},
		"done":                               {pod(false, false, 0, time.Second), false, false},
		"done, another container failed":     {pod(false, false, 0, time.Second), true, false},
		"deleted while it ran":               {pod(true, false, 0, 0), false, true},
		"stopped by the deletion":            {pod(true, false, 0, 5*time.Second), false, true},
		"done before the deletion":           {pod(true, false, 0, -5*time.Second), false, false},
		"stopped by the eviction":            {pod(false, true, 0, 5*time.Second), true, true},
		"done before the eviction":           {pod(false, true, 0, -5*time.Second), true, false},
		"stopped, then deleted":              {deletedLater, true, true},
		"evicted without a condition":        {overStorage, true, true},
		"crashed shortly before an eviction": {pod(false, true, 1, -5*time.Second), true, true},
	} {
		if got := runnerLost(tc.pod, tc.failed); got != tc.want {
			t.Errorf("%s: lost = %v, want %v", name, got, tc.want)
		}
	}
}
