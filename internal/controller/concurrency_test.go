package controller

import (
	"context"
	"errors"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	actionsv1alpha1 "github.com/duchaineo1/forgejo-runner-operator/api/v1alpha1"
	"github.com/duchaineo1/forgejo-runner-operator/internal/forgejo"
)

var _ = Describe("Concurrency", func() {
	const namespace = "concurrency-test"

	It("serves a scale set while the Forgejo of another one doesn't answer", func() {
		Expect(k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}})).To(Succeed())
		mgr, err := ctrl.NewManager(cfg, ctrl.Options{
			Scheme:  scheme.Scheme,
			Cache:   cache.Options{DefaultNamespaces: map[string]cache.Config{namespace: {}}},
			Metrics: metricsserver.Options{BindAddress: "0"},
		})
		Expect(err).NotTo(HaveOccurred())

		asked := make(chan string, 100)
		answer := make(chan struct{})
		reconciler := &RunnerScaleSetReconciler{
			Client: mgr.GetClient(), Scheme: mgr.GetScheme(),
			NewForgejoClient: func(
				_ context.Context, _ client.Client, _ string, cfg actionsv1alpha1.ForgejoConfig,
			) (*forgejo.Client, error) {
				asked <- cfg.URL
				if cfg.URL == "http://silent.example" {
					<-answer
				}
				return nil, errors.New("not in this test")
			},
		}
		Expect(reconciler.SetupWithManager(mgr)).To(Succeed())

		mgrCtx, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- mgr.Start(mgrCtx) }()
		defer func() {
			close(answer)
			stop()
			Expect(<-done).To(Succeed())
		}()

		for _, name := range []string{"silent", "other"} {
			url := "http://" + name + ".example"
			Expect(k8sClient.Create(ctx, &actionsv1alpha1.RunnerScaleSet{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
				Spec: actionsv1alpha1.RunnerScaleSetSpec{
					RunnerTemplate: actionsv1alpha1.RunnerTemplate{
						Forgejo: actionsv1alpha1.ForgejoConfig{
							URL:            url,
							Scope:          actionsv1alpha1.ForgejoScope{Kind: actionsv1alpha1.ScopeInstance},
							TokenSecretRef: actionsv1alpha1.SecretKeyRef{Name: "forgejo-token"},
						},
						Labels: []string{"docker:docker://node:24"},
					},
				},
			})).To(Succeed())
			Eventually(asked, "10s").Should(Receive(Equal(url)))
		}
	})
})
