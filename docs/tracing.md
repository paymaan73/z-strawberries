# Tracing and metrics with OpenTelemetry

z-strawberries can send traces and metrics to any OpenTelemetry backend over OTLP: Grafana
Tempo, Jaeger, Honeycomb, Datadog, New Relic, an OpenTelemetry Collector, and so on. It is
off by default. When it is off, nothing is set up and the cost is one boolean check per span.

## Turning it on

```bash
export ZSTRAWBERRIES_OTEL=on
export OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4317   # gRPC (the default protocol)
# or: OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf with http://otel-collector:4318
server/target/universal/stage/bin/z-strawberries
```

The server logs `OpenTelemetry: on (tracing and metrics over OTLP)` at startup. Everything
else is configured with the standard `OTEL_*` variables of the
[OpenTelemetry SDK](https://opentelemetry.io/docs/languages/java/configuration/). The ones
used most:

| Variable | Default | Meaning |
|---|---|---|
| `ZSTRAWBERRIES_OTEL` | `off` | `on` turns tracing and metrics export on |
| `OTEL_SDK_DISABLED` | `false` | `true` turns it off again, whatever `ZSTRAWBERRIES_OTEL` says |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | `http://localhost:4317` | the collector or backend |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | `grpc` | `grpc` or `http/protobuf` |
| `OTEL_EXPORTER_OTLP_HEADERS` | (none) | `key=value,...`, e.g. an API key of a SaaS backend |
| `OTEL_SERVICE_NAME` | `z-strawberries` | the service name of every span and metric |
| `OTEL_RESOURCE_ATTRIBUTES` | (none) | e.g. `deployment.environment=prod` |
| `OTEL_TRACES_SAMPLER`, `OTEL_TRACES_SAMPLER_ARG` | `parentbased_always_on` | e.g. `parentbased_traceidratio` and `0.1` to keep 10% |
| `OTEL_TRACES_EXPORTER` | `otlp` | `none` sends metrics only |
| `OTEL_METRICS_EXPORTER` | `otlp` | `none` sends traces only (Prometheus still scrapes `/metrics`) |
| `OTEL_METRIC_EXPORT_INTERVAL` | `60000` | milliseconds between metric exports |

Logs are not exported (`OTEL_LOGS_EXPORTER` is `none`); they go to stdout as before. Every
span and metric carries `service.version` (the server's version) and `zs.node` (`single`, or
the node id in a cluster).

## What is traced

One trace follows a job from the request that enqueued it to its last step, across retries,
restarts and cluster failover (the trace context is saved with the job):

```
POST /jobs                              SERVER    (the HTTP request)
  enqueue emails                        PRODUCER  (the job is written)
    job send-welcome                    CONSUMER  (from the time the job could start to its end)
      wait                                        (from ready to started: queue time)
      attempt 1                                   (one run of the handler; an error if it failed)
        step render                               (ctx.step; zs.step.skipped when done before)
        http POST https://mail/send     CLIENT    (a side effect; traceparent goes along)
      attempt 2
        step render                               (zs.step.skipped = true)
        http POST https://mail/send     CLIENT
      revert                                      (a stopped or cancelled job's undo)
        undo http POST https://mail/send
      killed                                      (a force kill: zs.kill.code)
    stuck                                         (marked stuck: from its last activity)
```

| Span | Attributes |
|---|---|
| HTTP server span (`GET /jobs/{id}`, ...) | `http.request.method`, `http.route`, `url.path`, `http.response.status_code`; 5xx is an error. `/livez`, `/readyz`, `/metrics`, `/events` and dashboard files are not traced |
| `enqueue <queue>` | `messaging.system`, `messaging.operation=publish`, `messaging.destination.name`, `zs.project`, `zs.job.id`, `zs.handler` |
| `job <handler>` | the same with `messaging.operation=process`, plus `zs.node`, `zs.job.status`, `zs.attempts`; an error when the job ends Failed |
| `attempt N` | `zs.attempt`; an error when that attempt failed |
| `step <name>` | `zs.step.skipped` |
| `<kind> <name>` (side effects) | `zs.side_effect.kind`, `zs.side_effect.seq` |
| `killed` | `zs.kill.code` (`killed`, `timeout`, `runtime_limit`); the `job` span also gets `zs.killed` and ends as an error |
| `stuck` | `zs.job.id`, `zs.idle.seconds`; from the job's last activity to the moment it was marked stuck, under its enqueue span (the stuck check runs outside the job) |

The `job` span starts when the job could start (its run time, or when it was enqueued) so its
length is what the job took from the user's point of view, waiting included. A job that
waits days (a delayed or cron job) gives a long span: most backends show it fine.

## Joining a trace of your own

Pass a [W3C traceparent](https://www.w3.org/TR/trace-context/) when you enqueue, and the job's
spans join your trace:

- **HTTP header.** `traceparent: 00-<trace id>-<span id>-01` on `POST /jobs` (any
  OpenTelemetry HTTP client sends it by itself). The enqueue span is a child of the request's
  server span, which is a child of your span.
- **Job field.** `"traceparent": "00-...-01"` in the request body, for clients that enqueue
  without an instrumented HTTP client or for a job enqueued on behalf of another trace. The
  field wins over the header.

```bash
curl -s localhost:8080/jobs -H 'content-type: application/json' \
  -H 'traceparent: 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01' \
  -d '{"queue":"emails","handler":"send-welcome","payload":{"to":"a@example.com"}}'
```

A job remembers the traceparent of its enqueue span in the `trace` field (visible in
`GET /jobs/{id}`), so its spans join the same trace on any node and after a restart.

## Propagation into handlers and webhooks

- **Webhooks and `ctx.http`.** Every HTTP call a job makes through its context carries a
  `traceparent` header of the side-effect span, so the receiving service continues the trace.
- **Scala handlers.** `ctx.traceparent` gives the current traceparent (an `Option[String]`)
  for clients that are not instrumented: put it on a message, a gRPC call, a log line.
- **Script workers.** JavaScript, Python and Ruby workers get it in the `TRACEPARENT`
  environment variable.

When tracing is off, none of these headers or variables are set.

## Metrics

With tracing on, the same metrics as `GET /metrics` (counters, gauges, histograms) are also
exported over OTLP every `OTEL_METRIC_EXPORT_INTERVAL`. Use one or the other: scrape
`/metrics` with Prometheus, or set `OTEL_METRICS_EXPORTER=none` to send traces only.

## Backends

### Grafana Tempo (and Grafana Alloy or the OpenTelemetry Collector)

Tempo receives OTLP directly on 4317 (gRPC) and 4318 (HTTP):

```bash
export ZSTRAWBERRIES_OTEL=on
export OTEL_EXPORTER_OTLP_ENDPOINT=http://tempo:4317
export OTEL_METRICS_EXPORTER=none        # Tempo stores traces; scrape /metrics with Prometheus
```

In Grafana, add Tempo as a data source and search for `service.name = z-strawberries`. With a
Collector or Alloy in between, point `OTEL_EXPORTER_OTLP_ENDPOINT` at it and let it send
traces to Tempo and metrics to Mimir or Prometheus (its `otlp` receiver and `otlphttp` /
`prometheusremotewrite` exporters).

### Jaeger

Jaeger 1.35 and newer (and Jaeger v2) accept OTLP:

```bash
docker run -d --name jaeger -p 16686:16686 -p 4317:4317 jaegertracing/all-in-one:latest
export ZSTRAWBERRIES_OTEL=on
export OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317
export OTEL_METRICS_EXPORTER=none        # Jaeger stores traces only
```

Open http://localhost:16686 and pick the `z-strawberries` service.

### Datadog

Through the Datadog Agent with OTLP ingest on (in `datadog.yaml`:
`otlp_config.receiver.protocols.grpc.endpoint: 0.0.0.0:4317`, or
`DD_OTLP_CONFIG_RECEIVER_PROTOCOLS_GRPC_ENDPOINT=0.0.0.0:4317` for the container):

```bash
export ZSTRAWBERRIES_OTEL=on
export OTEL_EXPORTER_OTLP_ENDPOINT=http://datadog-agent:4317
export OTEL_RESOURCE_ATTRIBUTES=deployment.environment=prod   # Datadog's env tag
```

Traces show in APM under the `z-strawberries` service and the metrics under the same names as
in `/metrics`. Datadog prefers delta temporality for counters: set
`OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE=delta`. An OpenTelemetry Collector with the
`datadog` exporter works the same way.

### Kubernetes (Helm chart)

```yaml
otel:
  enabled: true
  env:
    OTEL_EXPORTER_OTLP_ENDPOINT: http://otel-collector.observability:4317
    OTEL_EXPORTER_OTLP_PROTOCOL: grpc
```

The chart adds `k8s.pod.name` and `k8s.namespace.name` to the resource attributes; see
[deploy/helm/z-strawberries](../deploy/helm/z-strawberries/README.md).

## Troubleshooting

- **No spans.** Check the startup log line above, then the collector's address from inside
  the container. A failing exporter logs `Failed to export spans` warnings; jobs are never
  slowed down or failed by it (spans are sent in batches from a background thread, and
  dropped when the queue is full).
- **Spans arrive but are not linked.** The client did not send `traceparent`, or a proxy in
  between removed it; pass it in the job's `traceparent` field instead.
- **Too many spans.** Sample with `OTEL_TRACES_SAMPLER=parentbased_traceidratio` and
  `OTEL_TRACES_SAMPLER_ARG=0.1`; a job's spans are kept or dropped together.
