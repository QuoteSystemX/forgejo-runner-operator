package controller

import (
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	actionsv1alpha1 "github.com/duchaineo1/forgejo-runner-operator/api/v1alpha1"
)

const (
	// RunnerContainerName is the container the operator runs forgejo-runner in.
	// A container with this name in the user's template is merged into it.
	RunnerContainerName = "runner"
	// DinDContainerName is the docker:dind native sidecar.
	DinDContainerName = "dind"

	// Labels on everything the operator creates.
	LabelScaleSet        = "actions.quotesystemx.github.io/scale-set"
	LabelEphemeralRunner = "actions.quotesystemx.github.io/ephemeral-runner"
	LabelTemplateHash    = "actions.quotesystemx.github.io/template-hash"

	// Keys of the per-runner credentials Secret (key names, not credentials).
	SecretKeyToken    = "token"
	SecretKeyUUID     = "uuid"
	SecretKeyRunnerID = "runner-id"
	SecretKeyConfig   = "config.yaml" // #nosec G101 -- a key name

	credentialsVolume = "runner-credentials"
	credentialsPath   = "/run/forgejo-runner" // #nosec G101 -- a mount path
	dindSocketVolume  = "dind-socket"
	dindSocketDir     = "/run/dind"
	dindStorageVolume = "dind-storage"
	caVolume          = "forgejo-ca"
	caDir             = "/run/forgejo-ca"

	// runnerUID is the forgejo-runner image's user; dockerd gives this group
	// the socket so the runner never needs root.
	runnerUID = 1000

	defaultDinDImage         = "docker:29-dind"
	defaultRootlessDinDImage = "docker:29-dind-rootless"

	allCapabilities corev1.Capability = "ALL"

	// defaultJobImage has git, curl, jq and Node.js, and needs no login.
	defaultJobImage = "ghcr.io/actions/actions-runner:2.339.1"
	// jobImageUID is the user of defaultJobImage and of images built on it.
	jobImageUID = 1001

	runnerBinaryVolume    = "runner-binary"
	runnerBinaryDir       = "/run/forgejo-runner-bin"
	runnerBinaryContainer = "runner-binary"

	pullSecretVolume = "image-pull-secret"      // #nosec G101 -- a volume name
	pullSecretDir    = "/run/image-pull-secret" // #nosec G101 -- a mount path

	// In Host mode the shared cache secret goes through this volume: an init
	// container writes the file, and the start script removes it again. The two
	// run as different users, and only a file's owner may remove it from the
	// volume's root, which is sticky: hence the shared directory below it.
	cacheHandoverVolume = "cache-secret-handover"
	cacheHandoverDir    = "/run/forgejo-cache-secret" // #nosec G101 -- a mount path
	cacheHandoverShared = cacheHandoverDir + "/shared"
	cacheHandoverFile   = cacheHandoverShared + "/secret"
	cacheHandoverPipe   = cacheHandoverShared + "/pipe"

	// copyRunner leaves the binary executable but not readable. Linux then
	// makes the process running it non-dumpable: job steps, which run as the
	// same user, can't read its memory, where it keeps the cache secret.
	copyRunner = `cp "$(command -v forgejo-runner)" ` + runnerBinaryDir +
		` && chmod 0111 ` + runnerBinaryDir + `/forgejo-runner`
	copyCacheSecret = ` && mkdir -m 0777 ` + cacheHandoverShared + ` && echo "$` + cacheSecretEnv + `" >` + cacheHandoverFile
	cacheSecretEnv  = "CACHE_SECRET"

	// takeCacheSecret removes the secret's file before the runner starts, and
	// hands the secret over through a pipe, which can be read only once. An s
	// from the image's environment would stay exported, hence the unset.
	takeCacheSecret = `set -e; read -r s <` + cacheHandoverFile + `; rm ` + cacheHandoverFile +
		`; mkfifo ` + cacheHandoverPipe + `; printf %s "$s" >` + cacheHandoverPipe + ` & unset s; `

	// hostModeStart puts the Node.js that defaultJobImage keeps off the PATH at
	// its end, for JavaScript actions. An image's own node comes first.
	hostModeStart = `PATH="$PATH:/home/runner/externals/node24/bin" exec "$0" "$@"`
)

// buildRunnerPod returns the pod that runs er's single job. uuid is the
// runner's Forgejo registration; its token is read from the credentials
// Secret named after er.
func buildRunnerPod(er *actionsv1alpha1.EphemeralRunner, uuid string) *corev1.Pod {
	tmpl := er.Spec.Template.DeepCopy()

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        er.Name,
			Namespace:   er.Namespace,
			Labels:      tmpl.Labels,
			Annotations: tmpl.Annotations,
		},
		Spec: tmpl.Spec,
	}
	if pod.Labels == nil {
		pod.Labels = map[string]string{}
	}
	pod.Labels[LabelScaleSet] = er.Spec.ScaleSetName
	pod.Labels[LabelEphemeralRunner] = er.Name
	pod.Labels[LabelTemplateHash] = er.Spec.TemplateHash

	spec := &pod.Spec
	spec.RestartPolicy = corev1.RestartPolicyNever
	if spec.AutomountServiceAccountToken == nil {
		spec.AutomountServiceAccountToken = ptr.To(false)
	}
	credentials := &corev1.SecretVolumeSource{SecretName: er.Name, DefaultMode: ptr.To[int32](0o440)}
	spec.Volumes = append(spec.Volumes, corev1.Volume{
		Name: credentialsVolume, VolumeSource: corev1.VolumeSource{Secret: credentials},
	})
	if spec.SecurityContext == nil {
		spec.SecurityContext = &corev1.PodSecurityContext{}
	}
	if spec.SecurityContext.FSGroup == nil {
		// Lets the non-root runner read the credentials volume.
		spec.SecurityContext.FSGroup = ptr.To[int64](runnerUID)
	}

	if ref := er.Spec.ImagePullSecretRef; ref != nil {
		spec.ImagePullSecrets = append(spec.ImagePullSecrets, *ref)
	}

	runner := runnerContainer(er, uuid, findRunnerContainer(spec.Containers))
	spec.Containers = upsertContainer(spec.Containers, runner)

	if ca := er.Spec.Forgejo.CABundleRef; ca != nil {
		spec.Volumes = append(spec.Volumes, corev1.Volume{
			Name: caVolume,
			VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
				LocalObjectReference: ca.LocalObjectReference,
				Items:                []corev1.KeyToPath{{Key: ca.Key, Path: "ca.crt"}},
			}},
		})
	}

	if er.Spec.ContainerMode == actionsv1alpha1.ContainerModeHost {
		spec.Volumes = append(spec.Volumes, corev1.Volume{
			Name: runnerBinaryVolume, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
		})
		prepare := corev1.Container{
			Name:            runnerBinaryContainer,
			Image:           er.Spec.RunnerImage,
			Command:         []string{"sh", "-c", copyRunner},
			Resources:       runner.Resources,
			SecurityContext: restrictedContext(runnerUID),
			VolumeMounts:    []corev1.VolumeMount{{Name: runnerBinaryVolume, MountPath: runnerBinaryDir}},
		}
		if er.Spec.Cache != nil {
			prepare.Command[2] += copyCacheSecret
			prepare.Env = []corev1.EnvVar{{Name: cacheSecretEnv, ValueFrom: &corev1.EnvVarSource{
				SecretKeyRef: &corev1.SecretKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{Name: er.Name}, Key: SecretKeyCacheSecret,
				},
			}}}
			prepare.VolumeMounts = append(prepare.VolumeMounts, corev1.VolumeMount{
				Name: cacheHandoverVolume, MountPath: cacheHandoverDir,
			})
			// Everything but the cache secret: job steps can read this volume.
			credentials.Items = []corev1.KeyToPath{
				{Key: SecretKeyConfig, Path: SecretKeyConfig},
				{Key: SecretKeyToken, Path: SecretKeyToken},
			}
			spec.Volumes = append(spec.Volumes, corev1.Volume{
				Name: cacheHandoverVolume, VolumeSource: corev1.VolumeSource{
					EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory},
				},
			})
		}
		spec.InitContainers = append(spec.InitContainers, prepare)
	} else {
		if ref := er.Spec.ImagePullSecretRef; ref != nil {
			spec.Volumes = append(spec.Volumes, corev1.Volume{
				Name: pullSecretVolume,
				VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{
					SecretName:  ref.Name,
					Items:       []corev1.KeyToPath{{Key: corev1.DockerConfigJsonKey, Path: "config.json"}},
					DefaultMode: ptr.To[int32](0o440),
				}},
			})
		}
		spec.Volumes = append(spec.Volumes,
			corev1.Volume{Name: dindSocketVolume, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
			corev1.Volume{Name: dindStorageVolume, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		)
		// A native sidecar: it starts (and its startupProbe passes) before
		// the runner, and is stopped once the runner exits, so the pod
		// completes when the job does.
		dind := dindContainer(er.Spec.DinD)
		if er.Spec.DinD != nil && er.Spec.DinD.Rootless {
			spec.HostUsers = ptr.To(false)
			makeRootless(&dind)
		}
		spec.InitContainers = append(spec.InitContainers, dind)
	}
	return pod
}

func runnerContainer(er *actionsv1alpha1.EphemeralRunner, uuid string, base *corev1.Container) corev1.Container {
	c := corev1.Container{Name: RunnerContainerName}
	if base != nil {
		c = *base.DeepCopy()
	}
	hostMode := er.Spec.ContainerMode == actionsv1alpha1.ContainerModeHost
	uid := int64(runnerUID)
	args := []string{"forgejo-runner"}
	if hostMode {
		uid = jobImageUID
		start := hostModeStart
		if er.Spec.Cache != nil {
			start = takeCacheSecret + start
			c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{
				Name: cacheHandoverVolume, MountPath: cacheHandoverDir,
			})
		}
		args = []string{"sh", "-c", start, runnerBinaryDir + "/forgejo-runner"}
	}
	switch {
	case c.Image != "":
	case !hostMode:
		c.Image = er.Spec.RunnerImage
	case er.Spec.JobImage != "":
		c.Image = er.Spec.JobImage
	default:
		c.Image = defaultJobImage
	}
	args = append(args,
		"--config", credentialsPath+"/"+SecretKeyConfig,
		"one-job",
		"--url", er.Spec.Forgejo.URL,
		"--uuid", uuid,
		"--token-url", "file:"+credentialsPath+"/"+SecretKeyToken,
	)
	for _, l := range er.Spec.Labels {
		args = append(args, "--label", l)
	}
	if er.Spec.JobHandle != "" {
		args = append(args, "--handle", er.Spec.JobHandle)
	}
	// Wait for the job: a waiting job may still be held back by a
	// concurrency group, and idle runners wait for any job.
	args = append(args, "--wait")
	c.Command = args
	c.Args = nil

	c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{
		Name: credentialsVolume, MountPath: credentialsPath, ReadOnly: true,
	})
	if er.Spec.Forgejo.CABundleRef != nil {
		c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{Name: caVolume, MountPath: caDir, ReadOnly: true})
		// Go reads every directory in SSL_CERT_DIR, so the system CAs stay trusted.
		c.Env = append(c.Env, corev1.EnvVar{Name: "SSL_CERT_DIR", Value: "/etc/ssl/certs:" + caDir})
	}
	if hostMode {
		c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{
			Name: runnerBinaryVolume, MountPath: runnerBinaryDir, ReadOnly: true,
		})
	} else {
		if er.Spec.ImagePullSecretRef != nil {
			c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{
				Name: pullSecretVolume, MountPath: pullSecretDir, ReadOnly: true,
			})
			c.Env = append(c.Env, corev1.EnvVar{Name: "DOCKER_CONFIG", Value: pullSecretDir})
		}
		c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{Name: dindSocketVolume, MountPath: dindSocketDir})
		c.Env = append(c.Env, corev1.EnvVar{Name: "DOCKER_HOST", Value: "unix://" + dindSocketDir + "/docker.sock"})
	}
	if c.SecurityContext == nil {
		c.SecurityContext = restrictedContext(uid)
	}
	return c
}

// cacheSecretPath is where the runner reads the shared cache secret.
func cacheSecretPath(er *actionsv1alpha1.EphemeralRunner) string {
	if er.Spec.ContainerMode == actionsv1alpha1.ContainerModeHost {
		return cacheHandoverPipe
	}
	return credentialsPath + "/" + SecretKeyCacheSecret
}

// restrictedContext runs a container as uid with no way to gain privileges.
func restrictedContext(uid int64) *corev1.SecurityContext {
	return &corev1.SecurityContext{
		RunAsNonRoot:             ptr.To(true),
		RunAsUser:                ptr.To(uid),
		AllowPrivilegeEscalation: ptr.To(false),
		Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{allCapabilities}},
		SeccompProfile:           &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
	}
}

func dindContainer(cfg *actionsv1alpha1.DinDConfig) corev1.Container {
	if cfg == nil {
		cfg = &actionsv1alpha1.DinDConfig{}
	}
	image := cfg.Image
	if image == "" {
		image = defaultDinDImage
	}
	// Starting the args with "dockerd" makes the image's entrypoint skip its
	// default hosts, which include an unauthenticated TCP listener on 2375.
	args := []string{
		"dockerd",
		"--host=unix://" + dindSocketDir + "/docker.sock",
		fmt.Sprintf("--group=%d", runnerUID),
	}
	if cfg.MTU != nil {
		args = append(args,
			fmt.Sprintf("--mtu=%d", *cfg.MTU),
			fmt.Sprintf("--default-network-opt=bridge=com.docker.network.driver.mtu=%d", *cfg.MTU),
		)
	}
	for _, m := range cfg.RegistryMirrors {
		args = append(args, "--registry-mirror="+m)
	}
	return corev1.Container{
		Name:          DinDContainerName,
		Image:         image,
		Args:          args,
		RestartPolicy: ptr.To(corev1.ContainerRestartPolicyAlways),
		SecurityContext: &corev1.SecurityContext{
			Privileged: ptr.To(true),
		},
		StartupProbe: &corev1.Probe{
			ProbeHandler: corev1.ProbeHandler{Exec: &corev1.ExecAction{
				Command: []string{"test", "-S", dindSocketDir + "/docker.sock"},
			}},
			PeriodSeconds:    1,
			FailureThreshold: 60,
		},
		VolumeMounts: []corev1.VolumeMount{
			{Name: dindSocketVolume, MountPath: dindSocketDir},
			{Name: dindStorageVolume, MountPath: "/var/lib/docker"},
		},
		Resources: cfg.Resources,
	}
}

// rootlessDinDScript starts dockerd as root of the pod's user namespace.
//
// The pod's cgroups are read-only without a privileged container, and only
// "dockerd --rootless" does without them. That mode expects RootlessKit, which
// has no more work here than to answer dockerd that ports need no forwarding.
const rootlessDinDScript = `if grep -q '^ *0 *0 ' /proc/self/uid_map; then
	echo "this node gave the pod no user namespace, see docs/container-modes.md" >&2
	exit 1
fi
mount -o bind,remount,rw /sys
mount --make-rshared /
export container=docker XDG_RUNTIME_DIR=/run ROOTLESSKIT_STATE_DIR=/run/rootlesskit
echo root:1:65535 | tee -a /etc/subuid >>/etc/subgid
rootlesskit --net=host --state-dir=$ROOTLESSKIT_STATE_DIR sleep infinity &
until [ -S $ROOTLESSKIT_STATE_DIR/api.sock ]; do sleep 0.1; done
exec docker-init -- "$@"`

// makeRootless turns the privileged dind container into one for a pod with
// hostUsers: false. Its capabilities count in the pod's user namespace only.
func makeRootless(c *corev1.Container) {
	if c.Image == defaultDinDImage {
		c.Image = defaultRootlessDinDImage
	}
	c.Command = []string{"sh", "-ec", rootlessDinDScript, "sh"}
	c.Args = append(c.Args, "--rootless", "--data-root=/var/lib/docker")
	c.SecurityContext = &corev1.SecurityContext{
		RunAsUser:       ptr.To[int64](0),
		Capabilities:    &corev1.Capabilities{Add: []corev1.Capability{allCapabilities}},
		ProcMount:       ptr.To(corev1.UnmaskedProcMount),
		SeccompProfile:  &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeUnconfined},
		AppArmorProfile: &corev1.AppArmorProfile{Type: corev1.AppArmorProfileTypeUnconfined},
	}
}

// runnerConfig is the forgejo-runner config file: the user's, if any.
// Connection settings come from flags, so the file must not hold any.
func runnerConfig(er *actionsv1alpha1.EphemeralRunner) string {
	if strings.TrimSpace(er.Spec.Config) == "" {
		return "log:\n  level: info\n"
	}
	return er.Spec.Config
}

func findRunnerContainer(cs []corev1.Container) *corev1.Container {
	for i := range cs {
		if cs[i].Name == RunnerContainerName {
			return &cs[i]
		}
	}
	return nil
}

// upsertContainer replaces the container named c.Name, or puts c first.
func upsertContainer(cs []corev1.Container, c corev1.Container) []corev1.Container {
	for i := range cs {
		if cs[i].Name == c.Name {
			cs[i] = c
			return cs
		}
	}
	return append([]corev1.Container{c}, cs...)
}
