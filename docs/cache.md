# Job cache

Each runner pod lives for one job, so by itself `actions/cache` (and the actions built on it, such as `setup-go` or `setup-node` with caching on) finds nothing to restore. The operator's chart can run a cache server for all runners. It keeps everything in an S3 bucket: on AWS, MinIO, or anything else that speaks S3.

```mermaid
flowchart LR
  subgraph runners["namespace of the runners"]
    step["job step"] --> proxy["cache proxy of the runner"]
  end
  subgraph operator["namespace of the operator"]
    server["cache server"]
  end
  proxy -->|signed request| server --> s3[("S3 bucket")]
```

Jobs never get the S3 keys and don't talk to S3. Without a cache server, caching is off.

## Turn it on

Create a bucket and keys for it. The keys need `s3:ListBucket` on the bucket, and on its objects `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`, `s3:ListMultipartUploadParts` and `s3:AbortMultipartUpload`. Put them into a Secret next to the operator:

```bash
kubectl -n forgejo-runner-operator create secret generic cache-s3 \
  --from-literal=AWS_ACCESS_KEY_ID=<id> --from-literal=AWS_SECRET_ACCESS_KEY=<key>
```

Then set in the values of the `forgejo-runner-operator` chart:

```yaml
cache:
  enable: true
  s3:
    endpoint: https://s3.example.com
    bucket: ci-cache
    secretName: cache-s3
```

| Value | Default | Description |
|---|---|---|
| `cache.s3.endpoint` | required | URL of the S3 server |
| `cache.s3.region` | | Region of the bucket |
| `cache.s3.bucket` | required | The bucket. The server does not create it. |
| `cache.s3.prefix` | | Where in the bucket entries are kept |
| `cache.s3.secretName` | | Secret with the keys. Without it, the pod uses its cloud identity, which you bind through `cache.serviceAccount.annotations`. |
| `cache.s3.caConfigMap` | | ConfigMap next to the operator with the CA certificates of the S3 server, for one behind a private CA. Any key, PEM. Trusted on top of the system CAs, and read when the pod starts. |
| `cache.maxAge` | `168h` | Entries nobody restored for this long are removed |
| `cache.maxRepositorySize` | `10Gi` | How much one repository may keep, and so the size of its largest entry, which can never be above 48 GiB |
| `cache.replicas` | `1` | The server keeps nothing in memory, so more replicas can share the bucket |
| `cache.resources` | | Resources of the cache server |

Every scale set uses the server from then on; idle runners are replaced. A set whose [`config`](runnerscaleset.md#runner-config) has a `cache` section keeps that instead. `cache: {enabled: false}` there turns caching off for one set.

If your runners have a [network policy](network-policy.md), let them reach the pods labelled `app.kubernetes.io/component: cache-server` in the operator's namespace, on port 4000.

## Who sees what

- **Repositories are kept apart.** The runner's proxy signs each request with the repository of the job. Scale sets in one namespace that serve the same Forgejo share its entries; other namespaces don't.
- **Pull requests can't change what others restore.** A run for a pull request restores what the branches saved, and saves for itself only.

That holds as long as a job can't read the secret its runner signs with, which depends on the [container mode](container-modes.md):

- `DinD`: steps run in their own container, and the secret stays in the runner's. That doesn't hold for a `name:host` label, whose steps run next to the runner, nor, unless [`dind.rootless`](container-modes.md#rootless) is set, for jobs that get the Docker socket or `container.privileged`: these can break out to the node.
- `Host`: steps run next to the runner, but the secret's file is gone before the runner starts, and Linux keeps steps out of the runner's memory. That doesn't hold if the [pod template](runnerscaleset.md#pod-template) runs the runner container as root, as privileged, or with `SYS_PTRACE`.

A job that does get the secret reaches the entries of the scale sets in its namespace. Give sets that run code you don't trust a namespace of their own.

The operator makes the key behind these secrets when it starts and keeps it in the Secret `forgejo-runner-operator-cache-key`. To replace it, delete that Secret, then restart the operator and after it the cache server. Runners started before that miss the cache.

## Cleanup

Once an hour the server removes entries not restored for `maxAge`, entries replaced by a newer one with the same key, and unfinished uploads. A repository above `maxRepositorySize` loses the entries of pull requests first, then those unused the longest. An entry stays for at least an hour after it was saved or restored, so the bucket can be larger for a while.

## Things to know

- **A cache that is down doesn't fail jobs.** Restoring misses, and saving gives a warning.
- **Entries come in chunks of at least 5 MiB.** `actions/cache` sends 32 MiB, unless `upload-chunk-size` says otherwise.
- **An upload can leave parts in the bucket** if the server is killed just as it begins. If your S3 server doesn't remove such parts by itself, give the bucket a lifecycle rule that aborts incomplete multipart uploads after a day.
- **Release candidates up to v0.5.0-rc.8** ran a cache server for each scale set, turned on by `spec.cache`. Take that out of your scale sets before you upgrade, or delete the objects named `<scale set>-cache` by hand: the operator no longer knows them.
- **Its [metrics](metrics.md#job-cache)** tell how often jobs find an entry, how much the bucket holds and whether S3 fails.
- **Deleting the chart** leaves the entries in the bucket and the key's Secret.
