package controller

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	actionsv1alpha1 "github.com/duchaineo1/forgejo-runner-operator/api/v1alpha1"
)

func testRunner() *actionsv1alpha1.EphemeralRunner {
	return &actionsv1alpha1.EphemeralRunner{
		ObjectMeta: metav1.ObjectMeta{Name: "linux-x1", Namespace: "ci"},
		Spec: actionsv1alpha1.EphemeralRunnerSpec{
			RunnerTemplate: actionsv1alpha1.RunnerTemplate{
				Forgejo: actionsv1alpha1.ForgejoConfig{URL: "https://code.example.com"},
				Labels: []string{
					"docker:docker://node:24",
					"ubuntu-latest:docker://node:24",
				},
				RunnerImage:   "code.forgejo.org/forgejo/runner:13.3.0",
				ContainerMode: actionsv1alpha1.ContainerModeDinD,
			},
			ScaleSetName: "linux",
			JobHandle:    "h-1",
			TemplateHash: "abc",
		},
	}
}

func TestBuildRunnerPodDinD(t *testing.T) {
	er := testRunner()
	er.Spec.DinD = &actionsv1alpha1.DinDConfig{
		MTU: ptr.To[int32](1450), RegistryMirrors: []string{"http://mirror:5000"},
	}
	pod := buildRunnerPod(er, "uuid-1")

	if pod.Spec.RestartPolicy != corev1.RestartPolicyNever {
		t.Errorf("restartPolicy = %s", pod.Spec.RestartPolicy)
	}
	if !ptr.Equal(pod.Spec.AutomountServiceAccountToken, ptr.To(false)) {
		t.Error("service account token is mounted")
	}
	for k, v := range map[string]string{LabelScaleSet: "linux", LabelEphemeralRunner: "linux-x1", LabelTemplateHash: "abc"} {
		if pod.Labels[k] != v {
			t.Errorf("label %s = %q, want %q", k, pod.Labels[k], v)
		}
	}

	runner := findRunnerContainer(pod.Spec.Containers)
	if runner == nil {
		t.Fatal("no runner container")
	}
	want := "forgejo-runner --config /run/forgejo-runner/config.yaml one-job --url https://code.example.com " +
		"--uuid uuid-1 --token-url file:/run/forgejo-runner/token " +
		"--label docker:docker://node:24 --label ubuntu-latest:docker://node:24 --handle h-1 --wait"
	if got := strings.Join(runner.Command, " "); got != want {
		t.Errorf("command =\n  %s\nwant\n  %s", got, want)
	}
	if !slices.Contains(runner.Env, corev1.EnvVar{Name: "DOCKER_HOST", Value: "unix:///run/dind/docker.sock"}) {
		t.Errorf("runner env = %v", runner.Env)
	}
	if sc := runner.SecurityContext; sc == nil || !ptr.Equal(sc.RunAsNonRoot, ptr.To(true)) {
		t.Error("runner is not forced non-root")
	}

	if len(pod.Spec.InitContainers) != 1 {
		t.Fatalf("init containers = %d", len(pod.Spec.InitContainers))
	}
	dind := pod.Spec.InitContainers[0]
	if !ptr.Equal(dind.RestartPolicy, ptr.To(corev1.ContainerRestartPolicyAlways)) {
		t.Error("dind is not a native sidecar")
	}
	if dind.Args[0] != "dockerd" {
		t.Errorf("dind args must start with dockerd to skip the TCP listener: %v", dind.Args)
	}
	for _, a := range dind.Args {
		if strings.Contains(a, "tcp://") {
			t.Errorf("dind listens on TCP: %s", a)
		}
	}
	for _, a := range []string{"--mtu=1450", "--default-network-opt=bridge=com.docker.network.driver.mtu=1450", "--registry-mirror=http://mirror:5000", "--group=1000"} {
		if !slices.Contains(dind.Args, a) {
			t.Errorf("dind args %v lack %s", dind.Args, a)
		}
	}
}

func TestBuildRunnerPodRootless(t *testing.T) {
	er := testRunner()
	er.Spec.DinD = &actionsv1alpha1.DinDConfig{Image: "docker:29-dind", Rootless: true}
	pod := buildRunnerPod(er, "uuid-1")

	if !ptr.Equal(pod.Spec.HostUsers, ptr.To(false)) {
		t.Error("the pod shares the node's user namespace")
	}
	dind := pod.Spec.InitContainers[0]
	if dind.Image != "docker:29-dind-rootless" {
		t.Errorf("the default image has no rootlesskit: %s", dind.Image)
	}
	if !slices.Contains(dind.Args, "--rootless") || !slices.Contains(dind.Command, rootlessDinDScript) {
		t.Errorf("dind runs %v %v", dind.Command, dind.Args)
	}
	if !ptr.Equal(dind.SecurityContext.RunAsUser, ptr.To[int64](0)) {
		t.Error("dockerd runs as the image's user, who can't mount")
	}

	er.Spec.DinD.Image = "registry.example.com/dind:1"
	if got := buildRunnerPod(er, "uuid-1").Spec.InitContainers[0].Image; got != er.Spec.DinD.Image {
		t.Errorf("image = %s", got)
	}
	er.Spec.DinD.Rootless = false
	if pod := buildRunnerPod(er, "uuid-1"); pod.Spec.HostUsers != nil {
		t.Error("hostUsers is set without rootless")
	}
}

func TestBuildRunnerPodPrivateImage(t *testing.T) {
	er := testRunner()
	er.Spec.ImagePullSecretRef = &corev1.LocalObjectReference{Name: "registry"}
	pod := buildRunnerPod(er, "uuid-1")
	if !slices.Contains(pod.Spec.ImagePullSecrets, *er.Spec.ImagePullSecretRef) {
		t.Errorf("imagePullSecrets = %v", pod.Spec.ImagePullSecrets)
	}
	runner := findRunnerContainer(pod.Spec.Containers)
	if !slices.Contains(runner.Env, corev1.EnvVar{Name: "DOCKER_CONFIG", Value: pullSecretDir}) {
		t.Error("the runner has no login for the images it pulls")
	}

	er.Spec.ContainerMode = actionsv1alpha1.ContainerModeHost
	er.Spec.JobImage = "registry.example.com/ci/tools:1"
	pod = buildRunnerPod(er, "uuid-1")
	if !slices.Contains(pod.Spec.ImagePullSecrets, *er.Spec.ImagePullSecretRef) {
		t.Errorf("host mode: imagePullSecrets = %v", pod.Spec.ImagePullSecrets)
	}
	if got := findRunnerContainer(pod.Spec.Containers).Image; got != er.Spec.JobImage {
		t.Errorf("host mode: image = %s", got)
	}
	for _, v := range pod.Spec.Volumes {
		if v.Name == pullSecretVolume {
			t.Error("host mode: steps can read the registry login")
		}
	}
}

func TestBuildRunnerPodHostMode(t *testing.T) {
	er := testRunner()
	er.Spec.ContainerMode = actionsv1alpha1.ContainerModeHost
	pod := buildRunnerPod(er, "uuid-1")

	runner := findRunnerContainer(pod.Spec.Containers)
	if init := pod.Spec.InitContainers; len(init) != 1 || init[0].Image != er.Spec.RunnerImage {
		t.Errorf("init containers = %v, want one that copies forgejo-runner from its image", init)
	}
	if runner.Image != defaultJobImage {
		t.Errorf("image = %s, want %s", runner.Image, defaultJobImage)
	}
	if got := runner.Command[3]; got != "/run/forgejo-runner-bin/forgejo-runner" {
		t.Errorf("runs %s, want the copied binary", got)
	}
	for _, e := range runner.Env {
		if e.Name == "DOCKER_HOST" {
			t.Error("host mode sets DOCKER_HOST")
		}
	}
}

// A runner without a job starts once the file has its handle, with the same
// arguments as one that had it from the start.
func TestIdleRunnerWaitsForItsJob(t *testing.T) {
	bin, file := t.TempDir(), filepath.Join(t.TempDir(), "handle")
	if err := os.WriteFile(bin+"/forgejo-runner", []byte("#!/bin/sh\nprintf '%s ' \"$@\"; env | grep h-1 || true\n"), 0o755); err != nil { // #nosec G306 -- a script
		t.Fatal(err)
	}
	for _, mode := range []actionsv1alpha1.ContainerMode{actionsv1alpha1.ContainerModeDinD, actionsv1alpha1.ContainerModeHost} {
		start := func(er *actionsv1alpha1.EphemeralRunner) (*exec.Cmd, *bytes.Buffer) {
			args := slices.Clone(findRunnerContainer(buildRunnerPod(er, "uuid-1").Spec.Containers).Command)
			for i := range args {
				args[i] = strings.NewReplacer(jobDir+"/handle", file, runnerBinaryDir, bin).Replace(args[i])
			}
			cmd := exec.CommandContext(t.Context(), args[0], args[1:]...) // #nosec G204 -- our own command
			cmd.Path, _ = exec.LookPath(args[0])
			if args[0] == "forgejo-runner" {
				cmd.Path, cmd.Err = bin+"/forgejo-runner", nil
			}
			cmd.Env = append(os.Environ(), "PATH="+bin+":"+os.Getenv("PATH"))
			out := &bytes.Buffer{}
			cmd.Stdout, cmd.Stderr = out, out
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			return cmd, out
		}
		writeHandle := func(s string) {
			if err := os.WriteFile(file, []byte(s), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		er := testRunner()
		er.Spec.ContainerMode = mode
		cmd, want := start(er)
		if err := cmd.Wait(); err != nil {
			t.Fatalf("%s: %v: %s", mode, err, want)
		}

		er.Spec.JobHandle = ""
		writeHandle("")
		cmd, out := start(er)
		writeHandle("h-1") // without a newline, like the kubelet
		if err := cmd.Wait(); err != nil {
			t.Fatalf("%s: %v: %s", mode, err, out)
		}
		gotArgs, wantArgs := strings.Fields(out.String()), strings.Fields(want.String())
		slices.Sort(gotArgs)
		slices.Sort(wantArgs)
		if !slices.Equal(gotArgs, wantArgs) {
			t.Errorf("%s: an idle runner runs with %q, want %q", mode, out, want)
		}

		// As process 1, the shell would ignore a signal it has no trap for.
		script := findRunnerContainer(buildRunnerPod(er, "uuid-1").Spec.Containers).Command[2]
		if !strings.Contains(script, "trap 'exit 0' TERM; while") {
			t.Errorf("%s: a waiting runner would not stop when told to", mode)
		}
	}
}

func TestHostModeHidesTheCacheSecretFromSteps(t *testing.T) {
	er := testRunner()
	er.Spec.ContainerMode = actionsv1alpha1.ContainerModeHost
	er.Spec.Cache = testCacheRef
	pod := buildRunnerPod(er, "uuid-1")

	readable := map[string]bool{}
	for _, v := range pod.Spec.Volumes {
		if s := v.Secret; s != nil {
			readable[v.Name] = len(s.Items) == 0 || slices.ContainsFunc(s.Items, func(i corev1.KeyToPath) bool {
				return i.Key == SecretKeyCacheSecret
			})
		}
	}
	for _, m := range findRunnerContainer(pod.Spec.Containers).VolumeMounts {
		if readable[m.Name] {
			t.Errorf("steps can read the cache secret in volume %s", m.Name)
		}
	}
	// A binary its user can't read keeps the runner's memory closed to steps.
	if cmd := pod.Spec.InitContainers[0].Command[2]; !strings.Contains(cmd, "chmod 0111 /run/forgejo-runner-bin/forgejo-runner") {
		t.Errorf("the runner's binary stays readable: %s", cmd)
	}
}

func TestCacheSecretHandover(t *testing.T) {
	dir := t.TempDir()
	run := func(script string, env ...string) string {
		cmd := exec.CommandContext(t.Context(), "sh", "-c", strings.ReplaceAll(script, cacheHandoverDir, dir), dir)
		cmd.Env = append(os.Environ(), env...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("%s: %v: %s", script, err, out)
		}
		return string(out)
	}
	run("true"+copyCacheSecret, cacheSecretEnv+"=s3cret")

	// The runner is another user than the init container. It can remove the
	// file only from a directory that all may write to and that isn't sticky.
	info, err := os.Stat(dir + "/shared")
	if err != nil {
		t.Fatal(err)
	}
	if mode := info.Mode(); mode.Perm() != 0o777 || mode&os.ModeSticky != 0 {
		t.Errorf("the secret's directory has mode %s: another user can't remove the file", mode)
	}

	out := run(takeCacheSecret+`[ ! -e "$0/shared/secret" ] || echo "file left"; env | grep s3cret || true; cat "$0/shared/pipe"`,
		"s=from the image") // stays exported when read sets it
	if out != "s3cret" {
		t.Errorf("runner reads %q, want the secret, in no file or variable", out)
	}
}

func TestBuildRunnerPodMergesTemplate(t *testing.T) {
	er := testRunner()
	er.Spec.Template = corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"team": "infra"}},
		Spec: corev1.PodSpec{
			NodeSelector: map[string]string{"kubernetes.io/arch": "amd64"},
			Containers: []corev1.Container{
				{Name: "sidecar", Image: "busybox"},
				{
					Name:      RunnerContainerName,
					Image:     "registry.example.com/runner:custom",
					Env:       []corev1.EnvVar{{Name: "FOO", Value: "bar"}},
					Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("2Gi")}},
				},
			},
		},
	}
	pod := buildRunnerPod(er, "uuid-1")

	if pod.Labels["team"] != "infra" || pod.Spec.NodeSelector["kubernetes.io/arch"] != "amd64" {
		t.Error("template metadata or spec dropped")
	}
	if len(pod.Spec.Containers) != 2 {
		t.Fatalf("containers = %d", len(pod.Spec.Containers))
	}
	runner := findRunnerContainer(pod.Spec.Containers)
	if runner.Image != "registry.example.com/runner:custom" {
		t.Errorf("image = %s", runner.Image)
	}
	if !slices.Contains(runner.Env, corev1.EnvVar{Name: "FOO", Value: "bar"}) {
		t.Error("template env dropped")
	}
	if runner.Resources.Limits.Memory().String() != "2Gi" {
		t.Error("template resources dropped")
	}
	if len(er.Spec.Template.Spec.Containers[1].Env) != 1 {
		t.Error("buildRunnerPod mutated the template")
	}
}

func TestBuildRunnerPodCABundle(t *testing.T) {
	er := testRunner()
	er.Spec.Forgejo.CABundleRef = &corev1.ConfigMapKeySelector{
		LocalObjectReference: corev1.LocalObjectReference{Name: "internal-ca"}, Key: "ca.pem",
	}
	pod := buildRunnerPod(er, "uuid-1")
	runner := findRunnerContainer(pod.Spec.Containers)
	if !slices.Contains(runner.Env, corev1.EnvVar{Name: "SSL_CERT_DIR", Value: "/etc/ssl/certs:/run/forgejo-ca"}) {
		t.Errorf("env = %v", runner.Env)
	}
}
