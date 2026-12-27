package controller

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

var _ = Describe("Manager cache", func() {
	const namespace = "memory-test"

	It("holds only the operator's objects and still reads the user's Secrets and ConfigMaps", func() {
		cacheOptions, err := CacheOptions()
		Expect(err).NotTo(HaveOccurred())
		mgr, err := ctrl.NewManager(cfg, ctrl.Options{
			Scheme:  scheme.Scheme,
			Cache:   cacheOptions,
			Client:  ClientOptions(),
			Metrics: metricsserver.Options{BindAddress: "0"},
		})
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}})).To(Succeed())
		meta := func(name string) metav1.ObjectMeta {
			m := metav1.ObjectMeta{Name: name, Namespace: namespace}
			if name == "own" {
				m.Labels = map[string]string{LabelScaleSet: "set"}
			}
			return m
		}
		objects := func(name string) []client.Object {
			podSpec := corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "i"}}}
			app := map[string]string{"app": name}
			return []client.Object{
				&corev1.Pod{ObjectMeta: meta(name), Spec: podSpec},
				&corev1.Secret{ObjectMeta: meta(name)},
				&corev1.Service{ObjectMeta: meta(name), Spec: corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: 80}}}},
				&corev1.PersistentVolumeClaim{ObjectMeta: meta(name), Spec: corev1.PersistentVolumeClaimSpec{
					AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					Resources: corev1.VolumeResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
					},
				}},
				&appsv1.Deployment{ObjectMeta: meta(name), Spec: appsv1.DeploymentSpec{
					Selector: &metav1.LabelSelector{MatchLabels: app},
					Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: app}, Spec: podSpec},
				}},
				&networkingv1.NetworkPolicy{ObjectMeta: meta(name)},
			}
		}
		for _, name := range []string{"own", "foreign"} {
			for _, obj := range objects(name) {
				Expect(k8sClient.Create(ctx, obj)).To(Succeed())
			}
		}
		Expect(k8sClient.Create(ctx, &corev1.ConfigMap{ObjectMeta: meta("foreign")})).To(Succeed())

		// Before the start only a read that bypasses the cache succeeds.
		key := client.ObjectKey{Namespace: namespace, Name: "foreign"}
		Expect(mgr.GetClient().Get(ctx, key, &corev1.Secret{})).To(Succeed())
		Expect(mgr.GetClient().Get(ctx, key, &corev1.ConfigMap{})).To(Succeed())

		mgrCtx, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- mgr.Start(mgrCtx) }()
		defer func() {
			stop()
			Expect(<-done).To(Succeed())
		}()
		Expect(mgr.GetCache().WaitForCacheSync(mgrCtx)).To(BeTrue())

		for _, obj := range objects("own") {
			Expect(mgr.GetCache().Get(ctx, client.ObjectKeyFromObject(obj), obj)).To(Succeed(), "%T", obj)
		}
		for _, obj := range objects("foreign") {
			err := mgr.GetCache().Get(ctx, client.ObjectKeyFromObject(obj), obj)
			Expect(apierrors.IsNotFound(err)).To(BeTrue(), "%T: %v", obj, err)
		}
	})
})
