# Getting started

## Install the operator

```bash
helm install forgejo-runner-operator oci://ghcr.io/quotesystemx/forgejo-runner-operator \
  --version X.Y.Z --namespace forgejo-runner-operator --create-namespace
```

Take the version from the [releases](https://github.com/QuoteSystemX/forgejo-runner-operator/releases), without the leading `v`. Coming from an older version, read the [release notes](releases/v0.6.0.md) first.

This installs the CRDs and the controller. Chart values are documented in [`dist/chart/values.yaml`](https://github.com/QuoteSystemX/forgejo-runner-operator/blob/main/dist/chart/values.yaml).

### Verify the signatures

Every version from 0.5.0 on is signed by the workflow that built it, without a key to keep. [Cosign](https://docs.sigstore.dev/cosign/system_config/installation/) 3 checks that the image and both charts come from this repository:

```bash
for artifact in forgejo-runner-operator:vX.Y.Z forgejo-runner-operator:X.Y.Z forgejo-runner-scale-set:X.Y.Z; do
  cosign verify ghcr.io/quotesystemx/$artifact \
    --certificate-oidc-issuer https://token.actions.githubusercontent.com \
    --certificate-identity-regexp '^https://github\.com/QuoteSystemX/forgejo-runner-operator/\.github/workflows/release\.yml@refs/(heads/main|tags/v.*)$' || echo "NOT VERIFIED: $artifact"
done
```

The tag with a `v` is the image, those without are the charts.

### Two replicas

While the only replica restarts or its node is down, new jobs wait. Running jobs go on. With `--set controllerManager.replicas=2` a second replica stands by and takes over: within about 2 seconds after a planned stop (an upgrade, a node drain), within about 20 seconds after a crash.

If you scrape the metrics without the ServiceMonitor, see [Scraping](metrics.md#scraping) first.

### Only some namespaces

By default the operator serves the whole cluster and may read and write Secrets and pods in all of it. To give it rights only where your scale sets are, create those namespaces first (and skip `kubectl create namespace` below) and add them to the install command:

```bash
  --set 'watchNamespaces={ci,team-a}'
```

The operator ignores scale sets anywhere else. What stays cluster-wide: the CRDs, and with `metrics.enable` the right to check who asks for the metrics.

Delete the scale sets concerned first, and wait until `kubectl get ephemeralrunners.actions.quotesystemx.github.io -n <namespace>` is empty, in three cases: before you take a namespace off the list, before you delete a namespace, and before you set the list on an operator that served the whole cluster. Without its rights the operator can't clean up: the runners stay in Forgejo, and a namespace being deleted can hang. Delete a namespace only after it is off the list: with a listed one missing, the operator stops working at its next start.

## Create a Forgejo token

The operator registers and deletes runners through the Forgejo API. Forgejo only lets the **owner** of a scope manage its runners: collaborators get `403 user should be the owner of the repo`, even with admin rights. Create the access token (**Settings → Applications → Access tokens**) as that owner:

| Scope | Runners serve | Token owner | Token permission |
|---|---|---|---|
| `Repository` | one repository | the repository's owner (for an organization's repository, an owner of the organization) | `write:repository` |
| `Organization` | every repository of an organization | an owner of the organization | `write:organization` |
| `User` | every repository of the token's user | that user | `write:user` |
| `Instance` | the whole instance | a site administrator | `write:admin` |

The `Repository` and `Organization` scopes have been tested end to end. The permissions in the other rows follow Forgejo's token permission model.

For priorities by workflow, event or branch, to see which jobs wait for others, and for [job results](metrics.md#job-results) in the metrics, the token also needs `read:repository`. It is optional, see [Run details](runnerscaleset.md#run-details). To [start lost jobs again](runnerscaleset.md#lost-jobs), the token needs `write:repository` instead, and its user has to be able to write to the repositories.

Store the token in a Secret in the namespace the runners will run in:

```bash
kubectl create namespace ci
kubectl -n ci create secret generic forgejo-token --from-literal=token=<token>
```

The token is read only by the operator. It never goes into runner pods.

## Create a runner scale set

```yaml
apiVersion: actions.quotesystemx.github.io/v1alpha1
kind: RunnerScaleSet
metadata:
  name: linux
  namespace: ci
spec:
  forgejo:
    url: https://code.example.com
    scope:
      kind: Repository
      owner: my-org
      repository: my-repo
    tokenSecretRef:
      name: forgejo-token
  labels:
    - "k8s:docker://node:24-bookworm"
  maxRunners: 5
```

Or let Helm create it, one release per set. The values are the fields of `spec`:

```bash
helm install linux oci://ghcr.io/quotesystemx/forgejo-runner-scale-set --namespace ci \
  --version X.Y.Z \
  --set forgejo.url=https://code.example.com \
  --set forgejo.scope.kind=Repository,forgejo.scope.owner=my-org,forgejo.scope.repository=my-repo \
  --set 'labels={k8s:host}'
```

This chart uses [Host mode](container-modes.md#host) unless told otherwise: steps run in a public image, without Docker and without privileged pods. Its [`values.yaml`](https://github.com/QuoteSystemX/forgejo-runner-operator/blob/main/dist/scale-set-chart/values.yaml) shows how to set your own image and the login for it.

Then use the label in a workflow:

```yaml
# .forgejo/workflows/hello.yml
on: [push]
jobs:
  hello:
    runs-on: k8s
    steps:
      - uses: actions/checkout@v4
      - run: echo "Hello from $(hostname)"
```

Push it and watch a runner come and go:

```bash
watch kubectl -n ci get runnerscaleset,ephemeralrunners,pods
```

!!! tip "Pick labels no other runner has"
    Forgejo gives a job to any runner whose labels cover its `runs-on`. If a static runner on the same scope also advertises `k8s`, it can take the job first.

## Overlay networks

If your pod network's MTU is below 1500 (VXLAN overlays such as flannel's default use 1450), set it for the dind sidecar. Otherwise large downloads inside job containers stall:

```yaml
spec:
  dind:
    mtu: 1450
```

See [Container modes](container-modes.md).
