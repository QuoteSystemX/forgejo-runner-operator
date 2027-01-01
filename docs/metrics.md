# Metrics

The operator serves Prometheus metrics on its metrics endpoint (`:8443`, HTTPS, `/metrics`), next to the standard controller-runtime and Go runtime metrics. All of its own metrics start with `forgejo_runner_operator_`. The [cache server](cache.md) has an endpoint of its own.

## Scraping

The Helm chart creates the metrics Service by default (`metrics.enable: true`). To have the Prometheus Operator scrape it and the cache server, turn on the ServiceMonitors:

```yaml
prometheus:
  enable: true
```

The operator's endpoint checks who is asking: Prometheus's service account needs the `forgejo-runner-operator-metrics-reader` ClusterRole that the chart creates.

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: prometheus-forgejo-runner-operator-metrics
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: forgejo-runner-operator-metrics-reader
subjects:
  - kind: ServiceAccount
    name: prometheus-k8s        # your Prometheus's service account
    namespace: monitoring
```

Without cert-manager (`certmanager.enable: false`) the endpoint uses a self-signed certificate, and the ServiceMonitor skips verifying it. If you turn on `networkPolicy.enable`, only namespaces labelled `metrics: enabled` can reach the endpoint.

The cache server serves plain HTTP on port 8080 of the Service `forgejo-runner-operator-cache`, without a login: the metrics are totals and name no repository. Runner pods can't reach that port.

With [two replicas](getting-started.md#two-replicas), scrape each pod, as the ServiceMonitor does, and not the Service address, which leads to a random one. Only the active replica (`leader_election_master_status` is `1`) reports scale sets, runners and jobs. After a takeover these series continue under the new pod's labels, so aggregate them by `namespace` and `scaleset`.

## Grafana dashboard

[`dashboards/forgejo-runner-operator.json`](https://github.com/QuoteSystemX/forgejo-runner-operator/blob/main/dashboards/forgejo-runner-operator.json) shows the metrics below: scale set sizes against `minRunners` and `maxRunners`, why jobs wait, job results per repository, job queue and runner startup times, runner outcomes, Forgejo API health, the job cache, and the controllers' reconcile errors and work queues. Import it in Grafana (*Dashboards → New → Import*) and pick your Prometheus data source. With the Grafana Operator:

```yaml
apiVersion: grafana.integreatly.org/v1beta1
kind: GrafanaDashboard
metadata:
  name: forgejo-runner-operator
spec:
  instanceSelector:
    matchLabels:
      dashboards: grafana
  url: https://raw.githubusercontent.com/QuoteSystemX/forgejo-runner-operator/main/dashboards/forgejo-runner-operator.json
  datasources:
    - inputName: DS_PROMETHEUS
      datasourceName: Prometheus
```

CI jobs come in bursts, so latency quantiles are computed over a window you pick at the top (`1h` by default). A short window leaves gaps between jobs.

## Scale sets

Labelled by `namespace` and `scaleset`. These series are removed when the scale set is deleted.

| Metric | Type | Meaning |
|---|---|---|
| `forgejo_runner_operator_scaleset_waiting_jobs` | gauge | Jobs waiting in Forgejo that the set can serve. |
| `forgejo_runner_operator_scaleset_queued_jobs` | gauge | Jobs that have not started, by [`reason`](runnerscaleset.md#why-a-job-waits). Unlike `waiting_jobs`, it includes those that need other jobs first. |
| `forgejo_runner_operator_scaleset_runners` | gauge | The set's runners, by `state`: `idle` (started, no job yet) or `running`. |
| `forgejo_runner_operator_scaleset_min_runners` | gauge | `spec.minRunners`. |
| `forgejo_runner_operator_scaleset_max_runners` | gauge | `spec.maxRunners`. |
| `forgejo_runner_operator_scaleset_ready` | gauge | `1` when the last poll of Forgejo succeeded, `0` otherwise. |

The gauges match `status` and are updated on every poll.

## Runners and jobs

Also labelled by `namespace` and `scaleset`.

| Metric | Type | Meaning |
|---|---|---|
| `forgejo_runner_operator_runners_completed_total` | counter | EphemeralRunners that finished, by `phase` (`Succeeded`, `Failed`) and `reason` (`JobFinished`, `RunnerGone`, `RunnerFailed`, `PodDeleted`, `PodNotStarted`, `InvalidConfig`). |
| `forgejo_runner_operator_runner_startup_seconds` | histogram | For runners created for a job: time from the EphemeralRunner's creation until Forgejo reports the runner busy. Covers registration, pod scheduling, image pulls and the runner fetching its job. |
| `forgejo_runner_operator_job_queue_seconds` | histogram | Time from the scale set first seeing a job waiting until the runner created for it starts it. It is higher than startup time when `maxRunners` holds the job back. |

Both histograms are only as fine as the polling: a runner created for a job is checked every 2 seconds until it is seen busy (for up to 2 minutes, then every 15 seconds), and a job is first seen within one `pollInterval`, which the queue time does not include. Idle runners (from `minRunners`) are not observed, since how long they wait for a job says nothing about the operator. When the operator restarts, it forgets when it first saw the jobs that are still waiting, and their queue time counts from its first poll after the restart.

## Job results

Labelled by `namespace`, `scaleset` and `repository`, for the runners created for a job.

| Metric | Type | Meaning |
|---|---|---|
| `forgejo_runner_operator_jobs_completed_total` | counter | Jobs that ended, by `result`: `success`, `failure`, `cancelled`, `lost` (the runner failed or its pod was removed in the middle of the job; Forgejo shows such a job as failed) or `unknown`. |
| `forgejo_runner_operator_jobs_rerun_total` | counter | Jobs started again because their runner was lost, by `repository`. See [Lost jobs](runnerscaleset.md#lost-jobs). |
| `forgejo_runner_operator_job_duration_seconds` | histogram | How long the jobs that succeeded or failed ran, from Forgejo's times, without the time in the queue. |

When a runner is done, the operator asks Forgejo once how its job ended. That needs Forgejo 17 or newer and what [Run details](runnerscaleset.md#run-details) need. Without it every result is `unknown`, and there are no durations. An attempt counts as `unknown` too when the job was started again before the operator asked. Jobs whose `EphemeralRunner` somebody deleted are not counted.

## Forgejo API

| Metric | Type | Meaning |
|---|---|---|
| `forgejo_runner_operator_forgejo_requests_total` | counter | Forgejo API calls, by `operation` (`list_jobs`, `register_runner`, `get_runner`, `list_runners`, `delete_runner`, `declare_runner`, `get_run`, `list_run_jobs`, `get_job`, `update_task`, `rerun_job`) and `code` (the HTTP status, or `error` when no answer came). While the token lacks `read:repository`, `get_run` or `list_run_jobs` gets a 403 about once a minute, and `get_job` one for each finished job; see [Run details](runnerscaleset.md#run-details). |
| `forgejo_runner_operator_forgejo_request_duration_seconds` | histogram | API call latency, by `operation`. |

## Job cache

From the cache server.

| Metric | Type | Meaning |
|---|---|---|
| `forgejo_runner_operator_cache_lookups_total` | counter | Restores asked for, by `result`: `hit` (the exact key), `partial` (one of the `restore-keys`) or `miss`. |
| `forgejo_runner_operator_cache_requests_total` | counter | Requests of runners, by `operation` (`find`, `reserve`, `upload`, `commit`, `download`, `clean`) and `result`: `ok`, `refused` (the request was wrong), `failed` (S3 failed, see the log) or `canceled` (the runner went away). |
| `forgejo_runner_operator_cache_saved_bytes_total` | counter | Size of the entries saved. |
| `forgejo_runner_operator_cache_restored_bytes_total` | counter | Bytes read from S3 to restore entries. |
| `forgejo_runner_operator_cache_removed_entries_total` | counter | Entries removed by the cleanup. |
| `forgejo_runner_operator_cache_entries` | gauge | Entries in the bucket after the last cleanup, which runs at the start and then hourly. |
| `forgejo_runner_operator_cache_size_bytes` | gauge | Their size. |
| `forgejo_runner_operator_cache_s3_ready` | gauge | `1` when the last readiness check could use the bucket, `0` otherwise. A server that can't gets no requests, so `failed` stays low while S3 is down. |

With several replicas of the cache server, take the `sum` of the counters but the `max` of `entries` and `size_bytes`: each replica counts the whole bucket.

## Example alerts

```yaml
apiVersion: monitoring.coreos.com/v1
kind: PrometheusRule
metadata:
  name: forgejo-runner-operator
spec:
  groups:
    - name: forgejo-runner-operator
      rules:
        - alert: ForgejoRunnerScaleSetNotReady
          expr: min by (namespace, scaleset) (forgejo_runner_operator_scaleset_ready) == 0
          for: 10m
          annotations:
            summary: "Scale set {{ $labels.namespace }}/{{ $labels.scaleset }} can't reach Forgejo"
        - alert: ForgejoRunnerJobsStuck
          # Jobs have been waiting the whole time, with no runner busy.
          expr: |
            min by (namespace, scaleset) (min_over_time(forgejo_runner_operator_scaleset_waiting_jobs[15m])) > 0
            and on (namespace, scaleset)
            max by (namespace, scaleset) (max_over_time(forgejo_runner_operator_scaleset_runners{state="running"}[15m])) == 0
          annotations:
            summary: "Jobs for {{ $labels.namespace }}/{{ $labels.scaleset }} have waited 15m with no runner busy"
        - alert: ForgejoRunnerScaleSetAtMax
          expr: |
            sum by (namespace, scaleset) (forgejo_runner_operator_scaleset_runners)
              >= max by (namespace, scaleset) (forgejo_runner_operator_scaleset_max_runners)
            and max by (namespace, scaleset) (forgejo_runner_operator_scaleset_waiting_jobs) > 0
          for: 30m
          annotations:
            summary: "{{ $labels.namespace }}/{{ $labels.scaleset }} has been at maxRunners with jobs waiting for 30m"
        - alert: ForgejoRunnersFailing
          expr: |
            sum by (namespace, scaleset) (increase(forgejo_runner_operator_runners_completed_total{phase="Failed"}[1h])) > 3
          annotations:
            summary: "Runners of {{ $labels.namespace }}/{{ $labels.scaleset }} are failing"
        - alert: ForgejoRunnerCacheStorageFails
          expr: |
            forgejo_runner_operator_cache_s3_ready == 0
            or increase(forgejo_runner_operator_cache_requests_total{result="failed"}[15m]) > 3
          for: 5m
          annotations:
            summary: "The job cache can't use its S3 storage"
```

Some useful queries:

```promql
# Share of failed jobs per repository over a day, without the cancelled ones
sum by (repository) (increase(forgejo_runner_operator_jobs_completed_total{result="failure"}[1d]))
  / sum by (repository) (increase(forgejo_runner_operator_jobs_completed_total{result=~"success|failure"}[1d]))

# 90th percentile time from a job queueing to it starting, per scale set
histogram_quantile(0.9, sum by (namespace, scaleset, le) (rate(forgejo_runner_operator_job_queue_seconds_bucket[1h])))

# Forgejo API error ratio. 404s are left out: Forgejo deletes ephemeral
# runners after their job, so get_runner and delete_runner often get one.
sum(rate(forgejo_runner_operator_forgejo_requests_total{code=~"error|401|403|5.."}[5m]))
  / sum(rate(forgejo_runner_operator_forgejo_requests_total[5m]))
```
