package controller

import (
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// CacheOptions keeps only the operator's own objects in memory. By default the
// manager would hold every pod, Secret, Service and so on of the cluster, and
// its memory would grow with the cluster.
func CacheOptions() (cache.Options, error) {
	own, err := labels.NewRequirement(LabelScaleSet, selection.Exists, nil)
	if err != nil {
		return cache.Options{}, err
	}
	byLabel := cache.ByObject{Label: labels.NewSelector().Add(*own)}
	return cache.Options{ByObject: map[client.Object]cache.ByObject{
		&corev1.Pod{}:                   byLabel,
		&corev1.Secret{}:                byLabel,
		&corev1.Service{}:               byLabel,
		&corev1.PersistentVolumeClaim{}: byLabel,
		&appsv1.Deployment{}:            byLabel,
		&networkingv1.NetworkPolicy{}:   byLabel,
	}}, nil
}

// ClientOptions reads Secrets and ConfigMaps from the API server: the token
// and the CA bundle are the user's objects and don't carry our labels.
func ClientOptions() client.Options {
	return client.Options{Cache: &client.CacheOptions{
		DisableFor: []client.Object{&corev1.Secret{}, &corev1.ConfigMap{}},
	}}
}
