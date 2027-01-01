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

package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// ScopeKind is the level of Forgejo a RunnerScaleSet registers its runners at.
// +kubebuilder:validation:Enum=Instance;Organization;User;Repository
type ScopeKind string

const (
	// ScopeInstance registers runners for the whole instance (needs an admin token).
	ScopeInstance ScopeKind = "Instance"
	// ScopeOrganization registers runners for one organization.
	ScopeOrganization ScopeKind = "Organization"
	// ScopeUser registers runners for the user that owns the token.
	ScopeUser ScopeKind = "User"
	// ScopeRepository registers runners for one repository.
	ScopeRepository ScopeKind = "Repository"
)

// ForgejoScope says where runners are registered and which jobs they see.
// +kubebuilder:validation:XValidation:rule="self.kind != 'Organization' || (has(self.owner) && !has(self.repository))",message="Organization scope needs owner and no repository"
// +kubebuilder:validation:XValidation:rule="self.kind != 'Repository' || (has(self.owner) && has(self.repository))",message="Repository scope needs owner and repository"
// +kubebuilder:validation:XValidation:rule="!(self.kind == 'Instance' || self.kind == 'User') || (!has(self.owner) && !has(self.repository))",message="Instance and User scopes take no owner or repository"
type ForgejoScope struct {
	// Kind of scope.
	// +kubebuilder:default=Instance
	Kind ScopeKind `json:"kind"`

	// Owner is the organization (Organization scope) or the repository owner
	// (Repository scope).
	// +optional
	Owner string `json:"owner,omitempty"`

	// Repository name, for Repository scope.
	// +optional
	Repository string `json:"repository,omitempty"`
}

// ForgejoConfig is how the operator reaches Forgejo.
type ForgejoConfig struct {
	// URL of the Forgejo instance, e.g. https://code.example.com.
	// +kubebuilder:validation:Pattern=`^https?://`
	URL string `json:"url"`

	// Scope the runners are registered at.
	Scope ForgejoScope `json:"scope"`

	// TokenSecretRef names a Secret in the same namespace holding a Forgejo
	// access token, under the key "token" unless Key says otherwise. The token
	// must be allowed to manage runners at Scope.
	TokenSecretRef SecretKeyRef `json:"tokenSecretRef"`

	// CABundleRef optionally names a ConfigMap key with a PEM CA bundle, for
	// instances behind a private CA. It is used by the operator and mounted
	// into runner pods.
	// +optional
	CABundleRef *corev1.ConfigMapKeySelector `json:"caBundleRef,omitempty"`
}

// SecretKeyRef points at one key of a Secret in the same namespace.
type SecretKeyRef struct {
	// Name of the Secret.
	Name string `json:"name"`

	// Key in the Secret.
	// +kubebuilder:default=token
	// +optional
	Key string `json:"key,omitempty"`
}

// ContainerMode is how job steps run inside a runner pod.
// +kubebuilder:validation:Enum=DinD;Host
type ContainerMode string

const (
	// ContainerModeDinD adds a docker:dind native sidecar; job
	// containers run in it. Works with every workflow, needs privileged pods
	// or, with dind.rootless, user namespaces.
	ContainerModeDinD ContainerMode = "DinD"
	// ContainerModeHost runs job steps directly in the runner container
	// (labels with the "host" scheme). No privileges; the job image must
	// carry the tools the jobs need.
	ContainerModeHost ContainerMode = "Host"
)

// DinDConfig tunes the docker:dind sidecar.
type DinDConfig struct {
	// Image of the dind sidecar. The default becomes docker:29-dind-rootless
	// with rootless on; base your own image on it then.
	// +kubebuilder:default="docker:29-dind"
	// +optional
	Image string `json:"image,omitempty"`

	// Rootless runs the pod in its own user namespace: root in the pod, and
	// in the privileged dind container, is an ordinary user on the node.
	// Needs Kubernetes 1.33, containerd 2.0 and Linux 6.3 on the nodes.
	// Limits a job sets on its containers (docker run --memory) don't work;
	// those of the pod do.
	// +optional
	Rootless bool `json:"rootless,omitempty"`

	// MTU for dockerd's bridges. Set it to the pod network's MTU when that is
	// lower than 1500 (VXLAN overlays usually are), or large downloads in job
	// containers stall.
	// +kubebuilder:validation:Minimum=576
	// +optional
	MTU *int32 `json:"mtu,omitempty"`

	// RegistryMirrors are URLs of pull-through caches that dockerd tries
	// before Docker Hub. It doesn't use them for other registries.
	// +kubebuilder:validation:items:Pattern=`^https?://[^?#@\s]+$`
	// +optional
	RegistryMirrors []string `json:"registryMirrors,omitempty"`

	// Resources of the dind sidecar.
	// +optional
	Resources corev1.ResourceRequirements `json:"resources,omitempty"`
}

// RunnerTemplate is everything needed to register a runner and build its
// pod. A RunnerScaleSet copies it into each EphemeralRunner, so a runner can
// still clean up after its scale set is gone.
type RunnerTemplate struct {
	// Forgejo connection and registration scope.
	Forgejo ForgejoConfig `json:"forgejo"`

	// Labels the runners advertise, in forgejo-runner form
	// ("name:docker://image" or "name:host"). A waiting job is served by this
	// set only if every label in its runs-on is one of these names.
	// +kubebuilder:validation:MinItems=1
	Labels []string `json:"labels"`

	// RunnerImage is the forgejo-runner image (>= 12.8, for one-job).
	// +kubebuilder:default="code.forgejo.org/forgejo/runner:13.3.0"
	// +optional
	RunnerImage string `json:"runnerImage,omitempty"`

	// JobImage is what job steps run in (Host mode only; in DinD mode the
	// label names the image). It needs a shell and the tools the jobs use, not
	// forgejo-runner: the operator adds that from RunnerImage. Defaults to
	// GitHub's public ghcr.io/actions/actions-runner.
	// +optional
	JobImage string `json:"jobImage,omitempty"`

	// ImagePullSecretRef names a Secret of type kubernetes.io/dockerconfigjson
	// with access to private images: those of the pod, and in DinD mode the
	// ones the labels and workflows name.
	// +optional
	ImagePullSecretRef *corev1.LocalObjectReference `json:"imagePullSecretRef,omitempty"`

	// ContainerMode picks how job steps execute.
	// +kubebuilder:default=DinD
	// +optional
	ContainerMode ContainerMode `json:"containerMode,omitempty"`

	// DinD tunes the dind sidecar (DinD mode only).
	// +optional
	DinD *DinDConfig `json:"dind,omitempty"`

	// Config is a forgejo-runner config file (the runner, container and
	// cache sections; see `forgejo-runner generate-config`). The connection
	// to Forgejo is set by the operator and must not be in it.
	// +optional
	Config string `json:"config,omitempty"`

	// PodStartTimeout is how long the runner may take to start. After that it
	// fails and its job gets a new one. It has to cover waiting for a node and
	// pulling images.
	// +kubebuilder:default="10m"
	// +optional
	PodStartTimeout metav1.Duration `json:"podStartTimeout,omitempty"`

	// RerunLostJobs is how often a job is started again after its runner failed
	// or its pod was taken away in the middle of it. 0 turns it off. It needs
	// Forgejo 17 and a token with write:repository.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=10
	// +optional
	RerunLostJobs int32 `json:"rerunLostJobs,omitempty"`

	// Template is merged into every runner pod. A container named "runner"
	// in it is merged with the one the operator builds, so its resources,
	// env and volume mounts apply to the runner itself.
	// +kubebuilder:pruning:PreserveUnknownFields
	// +kubebuilder:validation:Schemaless
	// +optional
	Template corev1.PodTemplateSpec `json:"template,omitempty"`
}

// JobPriority gives the jobs it matches a priority. Every field that is set has
// to match; of the values in a field, one is enough. In them * stands for any
// characters. A rule with nothing but priority matches every job.
type JobPriority struct {
	// Priority of the jobs. Higher ones start first. Jobs that no rule matches
	// have 0.
	Priority int32 `json:"priority"`

	// Repositories of the job, as owner/name. Needs Forgejo 17, or Repository
	// scope.
	// +optional
	Repositories []string `json:"repositories,omitempty"`

	// Jobs are names of jobs, as Forgejo shows them.
	// +optional
	Jobs []string `json:"jobs,omitempty"`

	// Workflows are names of workflow files, like deploy.yml. This field,
	// events and refs need a token that may read repositories.
	// +optional
	Workflows []string `json:"workflows,omitempty"`

	// Events that started the workflow, as in its "on": push, pull_request, …
	// +optional
	Events []string `json:"events,omitempty"`

	// Refs are the branches and tags the workflow runs on, by their short
	// name. A pull request has one like #12.
	// +optional
	Refs []string `json:"refs,omitempty"`
}

// RunnerScaleSetSpec defines the desired state of RunnerScaleSet.
// +kubebuilder:validation:XValidation:rule="!has(self.jobImage) || self.containerMode == 'Host'",message="jobImage is for containerMode Host; in DinD mode the label names the image"
type RunnerScaleSetSpec struct {
	RunnerTemplate `json:",inline"`

	// MinRunners is how many idle runners to keep ready, so that jobs start
	// without waiting for a pod.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:default=0
	// +optional
	MinRunners int32 `json:"minRunners,omitempty"`

	// MaxRunners caps the runners (idle and busy) this set runs at once.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:default=10
	// +optional
	MaxRunners int32 `json:"maxRunners,omitempty"`

	// SlotSharing lets this scale set use the slots that others of its group
	// leave free, and the others use its own. Without it, maxRunners is a fixed
	// limit.
	// +optional
	SlotSharing *SlotSharing `json:"slotSharing,omitempty"`

	// PollInterval is how often Forgejo is asked for waiting jobs.
	// +kubebuilder:default="3s"
	// +optional
	PollInterval metav1.Duration `json:"pollInterval,omitempty"`

	// Priorities decide which waiting jobs get a free slot first. The first
	// rule that matches a job counts. Jobs of the same priority share the slots
	// between their repositories. No job waits forever: every 10 minutes the
	// oldest one of a lower priority gets a slot.
	// +kubebuilder:validation:MaxItems=50
	// +optional
	Priorities []JobPriority `json:"priorities,omitempty"`
}

// SlotSharing puts a scale set into a group. All runners of the group together
// take no more room than if every set ran its maxRunners.
type SlotSharing struct {
	// Group is a name of your choice. Scale sets of the same namespace with the
	// same group share their slots.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Group string `json:"group"`

	// RunnerSize is how much room one runner of this set takes compared to those
	// of the others: with 4, one runner here and four runners of size 1 stand
	// for each other.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=1000
	// +kubebuilder:default=1
	// +optional
	RunnerSize int32 `json:"runnerSize,omitempty"`
}

// QueuedJob is a job that has not started, and why.
type QueuedJob struct {
	// Repository of the job, as owner/name. Unknown before Forgejo 17, except
	// in Repository scope.
	// +optional
	Repository string `json:"repository,omitempty"`

	// Name of the job.
	Name string `json:"name"`

	// URL of the job. Empty before Forgejo 17.
	// +optional
	URL string `json:"url,omitempty"`

	// Priority of the job.
	// +optional
	Priority int32 `json:"priority,omitempty"`

	// Since is when the operator first saw the job waiting.
	// +optional
	Since *metav1.Time `json:"since,omitempty"`

	// Reason is RunnerStarting, RunnerNotStarted, RunnerFailed,
	// MaxRunnersReached, HeldByForgejo or NeedsOtherJobs.
	Reason string `json:"reason"`

	// Message explains the reason.
	// +optional
	Message string `json:"message,omitempty"`
}

// RunnerScaleSetStatus defines the observed state of RunnerScaleSet.
type RunnerScaleSetStatus struct {
	// WaitingJobs is how many waiting jobs this set can serve, as of the last poll.
	// +optional
	WaitingJobs int32 `json:"waitingJobs"`

	// CurrentRunners counts the set's EphemeralRunners.
	// +optional
	CurrentRunners int32 `json:"currentRunners"`

	// IdleRunners counts runners started but not yet given a job.
	// +optional
	IdleRunners int32 `json:"idleRunners"`

	// RunningRunners counts runners executing a job.
	// +optional
	RunningRunners int32 `json:"runningRunners"`

	// Queue are the first 20 jobs that have not started, in the order they get
	// runners, and why each one waits. The ones that need other jobs come last.
	// +listType=atomic
	// +optional
	Queue []QueuedJob `json:"queue,omitempty"`

	// LastPollTime is when Forgejo was last asked for waiting jobs.
	// +optional
	LastPollTime *metav1.Time `json:"lastPollTime,omitempty"`

	// ObservedGeneration is the generation the status reflects.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Conditions: Ready (Forgejo reachable and the token works) and RunDetails
	// (Forgejo tells about workflow runs what priorities and queue need).
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=rss
// +kubebuilder:validation:XValidation:rule="self.metadata.name.size() <= 46",message="name must be at most 46 characters: runner names add a suffix and must fit in a 63-character label value"
// +kubebuilder:printcolumn:name="Min",type=integer,JSONPath=`.spec.minRunners`
// +kubebuilder:printcolumn:name="Max",type=integer,JSONPath=`.spec.maxRunners`
// +kubebuilder:printcolumn:name="Waiting",type=integer,JSONPath=`.status.waitingJobs`
// +kubebuilder:printcolumn:name="Runners",type=integer,JSONPath=`.status.currentRunners`
// +kubebuilder:printcolumn:name="Running",type=integer,JSONPath=`.status.runningRunners`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// RunnerScaleSet keeps a pool of ephemeral Forgejo runners sized to the
// waiting jobs that match its labels.
type RunnerScaleSet struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of RunnerScaleSet
	// +required
	Spec RunnerScaleSetSpec `json:"spec"`

	// status defines the observed state of RunnerScaleSet
	// +optional
	Status RunnerScaleSetStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// RunnerScaleSetList contains a list of RunnerScaleSet
type RunnerScaleSetList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []RunnerScaleSet `json:"items"`
}
