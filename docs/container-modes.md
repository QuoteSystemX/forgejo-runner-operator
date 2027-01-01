# Container modes

forgejo-runner runs each job step in a container through a Docker API, or directly on its own host. `containerMode` picks which of these a runner pod supports.

| | `DinD` (default) | `Host` |
|---|---|---|
| Label form | `name:docker://image` | `name:host` |
| Steps run in | a container per job, in a dind sidecar | the runner container itself |
| `services:` and `container:` in workflows | yes | no |
| Privileged pod | yes (the dind sidecar), with [`rootless`](#rootless) only inside its own user namespace | no |
| Tools available to steps | anything in the label's image | only what `jobImage` has |

## DinD

The pod gets a `docker:dind` sidecar. Job containers run inside it, so workflows behave as they do on a regular forgejo-runner host.

How the sidecar is set up:

- **Native sidecar.** It starts before the runner, which waits for the Docker socket to exist, and it is stopped when the runner exits, so the pod completes with the job.
- **Unix socket only.** dockerd listens on a socket in a shared `emptyDir`. The image's default TCP listener (port 2375, unauthenticated when TLS is off) is never started.
- **Non-root runner.** The socket is group-owned by the runner's uid (1000), so the runner container runs as non-root without privilege escalation. Only the dind sidecar is privileged; [`rootless`](#rootless) keeps that inside the pod.
- **Fresh state per job.** `/var/lib/docker` is an `emptyDir`, so images are pulled again for every job. An [image cache](#image-cache) makes that faster.

### Rootless

A privileged container is root on the node: a job that controls its Docker daemon can break out. With `rootless` the pod gets [its own user namespace](https://kubernetes.io/docs/concepts/workloads/pods/user-namespaces/) (`hostUsers: false`). The sidecar is privileged only inside it: root in dockerd and in job containers is an ordinary user on the node, who can't open its disks or change its settings:

```yaml
spec:
  dind:
    rootless: true
```

Services, `docker build`, Buildx and the image cache work as before. What differs:

- **Nodes** need Kubernetes 1.33, containerd 2.0, runc 1.2 and Linux 6.3 or newer, but no settings of their own. On other nodes the pod doesn't start: its events or the sidecar's log say why. Nodes of Kind need [a workaround](https://github.com/QuoteSystemX/forgejo-runner-operator/blob/main/Makefile) (`setup-test-e2e`).
- **Limits of single containers** (`docker run --memory`, `--cpus`) are ignored. Those in `dind.resources` hold for all of them together.
- **`docker run --privileged`** works, but gets no more of the node than an ordinary user: no writable cgroups, so kind, k3d and systemd don't start in it, and no devices that only root or a group may open. Emulating other architectures (`docker/setup-qemu-action`) needs Linux 6.7.
- **Your own `dind.image`** must be based on a `-rootless` tag of `docker`. Its entrypoint isn't run.
- **The pod template** can't use `hostNetwork`, `hostPID` or `hostIPC`, and its volumes must be on a file system with ID-mapped mounts. ext4, XFS, Btrfs and tmpfs have them, NFS doesn't.
- **Pod Security**: the namespace must still allow the `privileged` level, because the sidecar's `privileged` is still in the pod's spec.

The kernel is still shared, and the sidecar runs without seccomp and AppArmor filters: a kernel bug can still let a job out. Run code you don't trust on nodes of its own.

### MTU

dockerd's bridges default to an MTU of 1500. On pod networks with a lower MTU (VXLAN overlays usually use 1450), packets from job containers get dropped and large downloads stall. Set `dind.mtu` to your pod network's MTU:

```yaml
spec:
  dind:
    mtu: 1450
```

This sets both the default bridge and the per-job networks forgejo-runner creates.

### Image cache

`dind.registryMirrors` lists pull-through caches that dockerd asks before Docker Hub, for job images and other images the runner pulls. A `docker pull` in a job uses them too if the [runner config](runnerscaleset.md#runner-config) gives jobs the daemon (`container.docker_host: automount`):

```yaml
spec:
  dind:
    registryMirrors:
      - http://docker-hub-cache.ci.svc:5000
```

Any registry that can [mirror Docker Hub](https://docs.docker.com/docker-hub/image-library/mirror/) works, for example the `registry` image with `REGISTRY_PROXY_REMOTEURL=https://registry-1.docker.io`. The operator doesn't run one.

dockerd uses mirrors for Docker Hub only. For other registries, such as ghcr.io, put a copy of the image in a registry near the cluster and use that name in the label.

## Host

```yaml
spec:
  containerMode: Host
  labels:
    - "native:host"
```

Steps run directly in the runner container, with no Docker. The pod needs no privileges, but steps can only use the tools in the image.

By default that is `ghcr.io/actions/actions-runner`, the public image ARC uses too. It needs no login and has git, curl, jq and the Node.js that JavaScript actions run on. Set `jobImage` to use another one. An init container adds forgejo-runner from `runnerImage`, so an image made for ARC works as it is, and a new forgejo-runner doesn't mean building your image again.

The image needs `sh`, and `node` on its `PATH` for JavaScript actions; with a cache also `rm` and `mkfifo`. Steps run as user 1001, the `runner` user of the default image. For an image with another user, set the container's `securityContext` in the [pod template](runnerscaleset.md#pod-template).

### Upgrading from 0.4

Up to 0.4 the tools came from `runnerImage`. Move that image to `jobImage` and drop `runnerImage`. If it is just the default, `code.forgejo.org/forgejo/runner`, only drop it. If it was built from the forgejo-runner image, its user is 1000, so also set `runAsUser: 1000` in the `securityContext` of the `runner` container. The same goes for a set that names such an image in its pod template.

### Your own image

Start from the public image and add what your jobs use:

```dockerfile
FROM ghcr.io/actions/actions-runner:2.339.1
USER root
RUN apt-get update && apt-get install -y --no-install-recommends make gcc libc6-dev && rm -rf /var/lib/apt/lists/*
ENV PATH=$PATH:/home/runner/externals/node24/bin
USER runner
```

A workflow next to it can build the image on every change. This one is for GitHub Actions and pushes to ghcr.io:

```yaml
# .github/workflows/runner-image.yml
on:
  push:
    branches: [main]
    paths: [runner.Dockerfile]
jobs:
  build:
    runs-on: ubuntu-latest
    permissions: {contents: read, packages: write}
    steps:
      - uses: actions/checkout@v4
      - uses: docker/login-action@v3
        with:
          registry: ghcr.io
          username: ${{ github.actor }}
          password: ${{ secrets.GITHUB_TOKEN }}
      - uses: docker/build-push-action@v6
        with:
          file: runner.Dockerfile
          push: true
          tags: ghcr.io/my-org/runner:${{ github.sha }}
```

It builds for amd64; for arm64 nodes add `platforms` and QEMU. Then set `jobImage` to the new tag. The `ENV` line puts the image's Node.js on the `PATH`, which only `Host` mode does by itself, so in `DinD` mode the same image works in a label: `native:docker://ghcr.io/my-org/runner:<tag>`.

Because every job gets a fresh pod, host mode does not share state between jobs either, except through a [cache](cache.md).

## Private images

Put the registry login in a Secret in the scale set's namespace, and name it in the set:

```bash
kubectl -n ci create secret docker-registry registry-login \
  --docker-server=ghcr.io --docker-username=<user> --docker-password=<token>
```

```yaml
spec:
  imagePullSecretRef:
    name: registry-login
```

The Secret must be of type `kubernetes.io/dockerconfigjson`, which this command creates. In `DinD` mode runner pods don't start without it; in `Host` mode only pulling a private image fails. The pod's events say why. Kubernetes uses it for the images of the pod. In `DinD` mode the runner also uses it for the images that labels and workflows name, so any workflow the set serves can run an image this login opens: give it read access only. Steps don't see the login itself, with the same exceptions as for the [cache secret](cache.md#who-sees-what) in `DinD` mode.

## Not supported (yet)

- **One pod per job container** (ARC's "kubernetes mode"). forgejo-runner has an experimental plug-in interface for this since 13.1, which the operator doesn't use yet.
