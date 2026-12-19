# z-strawberries Helm chart

Runs z-strawberries on Kubernetes: one server, or a 3 or 5 node Raft cluster, as a
StatefulSet with a volume per pod.

```bash
helm install jobs deploy/helm/z-strawberries -n jobs --create-namespace \
  --set apiKeys.existingSecret=zs-api-keys
kubectl -n jobs port-forward svc/jobs-z-strawberries 8080:8080
```

Requires Kubernetes 1.25 or newer and Helm 3.8 or newer. The image is
`ghcr.io/paymaan73/z-strawberries:<appVersion>` by default; build your own with the
repository's Dockerfile (see [docs/deployment.md](../../../docs/deployment.md#docker)) and set
`image.repository` and `image.tag`.

## Modes

**Single** (`mode: single`, the default): a StatefulSet of one pod with a PersistentVolumeClaim
for `/data`. Do not scale it: two servers must never share a data directory.

**Cluster** (`mode: cluster`): `cluster.replicas` pods (3 or 5) with stable network ids
`<release>-z-strawberries-0`, `-1`, `-2`, reached through a headless service. The chart:

- sets each pod's `ZSTRAWBERRIES_NODE_ID` to its pod name and builds `ZSTRAWBERRIES_CLUSTER`
  from the pod DNS names (`<pod>.<headless service>.<namespace>.svc:9090:8080`);
- publishes not-ready pods in the headless service, because the nodes must reach each other
  before any of them is ready;
- starts the pods in parallel (`podManagementPolicy: Parallel`): a new cluster has no ready
  node until a majority runs, so `OrderedReady` would wait for pod 0 forever. Rolling updates
  still replace one pod at a time and wait for `/readyz` before the next;
- adds a PodDisruptionBudget (`maxUnavailable: 1`), so a node drain or upgrade takes one node
  at a time and every project keeps a majority;
- spreads the pods over Kubernetes nodes (preferred anti-affinity) unless you set `affinity`;
- runs `z-strawberries node drain <pod> --wait` in a preStop hook, so a pod hands its
  projects to the others while it is still ready, before the stop signal.

The number of nodes is fixed at install: `cluster.replicas` is part of every node's member
list, and Raft membership changes are not automated. To change it, see
[docs/cluster.md](../../../docs/cluster.md).

## Shutdown and probes

| Setting | Value |
|---|---|
| `startupProbe` | `/livez`, up to 10 minutes (`probes.startup`), while the log is replayed |
| `livenessProbe` | `/livez` every 10 s, 6 failures |
| `readinessProbe` | `/readyz` every 2 s, 2 failures |
| `ZSTRAWBERRIES_SHUTDOWN_TIMEOUT_SECONDS` | `shutdownTimeoutSeconds` (25) |
| `terminationGracePeriodSeconds` | single: timeout + `terminationGraceExtraSeconds` (40); cluster: 2 x timeout + extra (65), since the drain in preStop and the handover on SIGTERM may each take the timeout |

## Values

The main ones; every value is in [values.yaml](values.yaml) with a comment.

| Value | Default | Meaning |
|---|---|---|
| `mode` | `single` | `single` or `cluster` |
| `cluster.replicas` | `3` | nodes in cluster mode (3 or 5) |
| `org`, `orgTitle` | `default` | the organization |
| `shutdownTimeoutSeconds` | `25` | how long running jobs may take to end on a stop |
| `jvm.maxHeap` | `512m` | `-Xmx`; keep it near 70% of the memory limit |
| `resources` | 250m CPU, 768Mi, limit 1Gi | requests and limits |
| `persistence.size`, `.storageClass` | `10Gi`, default class | the volume per pod |
| `apiKeys.existingSecret` | | a Secret with key `api-keys` (one key per line) |
| `apiKeys.keys` | `[]` | or keys the chart puts in its own Secret |
| `encryption.enabled` | `false` | [encryption at rest](../../../docs/encryption.md) |
| `encryption.existingSecret` / `.keys` | | a Secret with key `keys` (`id:base64` lines), or inline keys |
| `encryption.activeKeyId` | first key | the key new lines use |
| `backups.enabled` | `false` | [off-site backups](../../../docs/backups.md) to S3, MinIO or R2 |
| `backups.bucket`, `.endpoint`, `.region`, `.prefix` | | where they go |
| `backups.everyMinutes`, `.keep`, `.keepDays` | `60`, `24`, `0` | schedule and retention |
| `backups.credentials.existingSecret` | | a Secret with `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` (and optionally `AWS_SESSION_TOKEN`) |
| `otel.enabled`, `otel.env` | `false` | [OpenTelemetry](../../../docs/tracing.md) export and its `OTEL_*` variables |
| `publicUrl` | | the dashboard's address as people reach it (alert and Slack links, the SSO redirect) |
| `trustProxy` | `false` | take the audit log's client address from `X-Forwarded-For` (behind an Ingress) |
| `alerts.enabled`, `.everySeconds` | `true`, `10` | [alerts](../../../docs/alerts.md); rules and channels are made in the app |
| `alerts.smtp.host`, `.port`, `.tls`, `.from`, `.user` | | the SMTP server for email channels |
| `alerts.smtp.existingSecret` / `.password` | | a Secret with key `smtp-password`, or the password inline |
| `slack.enabled` | `false` | the [Slack app](../../../docs/slack.md) |
| `slack.project`, `.channels`, `.writeUsers` | `default` | the default project, channel to project, who may confirm changes |
| `slack.existingSecret` / `.signingSecret`, `.botToken` | | a Secret with keys `slack-signing-secret` and (optional) `slack-bot-token`, or inline values |
| `sso.enabled` | `false` | [single sign-on](../../../docs/security.md) for the dashboard |
| `sso.issuer`, `.clientId`, `.name`, `.scopes`, `.roles`, `.emailClaim`, `.groupsClaim`, `.redirectUrl`, `.sessionHours` | | the OpenID Connect provider and the role mapping (`ZSTRAWBERRIES_SSO_*`) |
| `sso.existingSecret` / `.clientSecret`, `.sessionSecret` | | a Secret with keys `sso-client-secret` and `session-secret`, or inline values; cluster mode needs the session secret and `apiKeys` |
| `assistant.writeMode` | `false` | lets the assistant, MCP and Slack offer changes (each still needs an operator, or a Slack write user, and a Confirm) |
| `assistant.existingSecret` | | a Secret with key `ANTHROPIC_API_KEY` for the Ask page and Slack answers |
| `serviceMonitor.enabled` | `false` | a Prometheus Operator ServiceMonitor for `/metrics` |
| `ingress.enabled` | `false` | an Ingress for the dashboard and API |
| `podDisruptionBudget.enabled` | `true` | cluster mode only |

### Secrets

Inline values (`apiKeys.keys`, `encryption.keys`, `backups.credentials.accessKeyId`,
`alerts.smtp.password`, `slack.signingSecret`, `slack.botToken`, `sso.clientSecret`,
`sso.sessionSecret`) go into a Secret the chart creates, and into the Helm release history. For production, create the
Secrets yourself (or with sealed-secrets, External Secrets, Vault) and name them:

```bash
kubectl -n jobs create secret generic zs-api-keys --from-literal=api-keys="$(openssl rand -hex 32)"
kubectl -n jobs create secret generic zs-encryption \
  --from-literal=keys="2026a:$(openssl rand -base64 32)"
kubectl -n jobs create secret generic zs-s3 \
  --from-literal=AWS_ACCESS_KEY_ID=... --from-literal=AWS_SECRET_ACCESS_KEY=...
kubectl -n jobs create secret generic zs-slack \
  --from-literal=slack-signing-secret=... --from-literal=slack-bot-token=xoxb-...
kubectl -n jobs create secret generic zs-sso \
  --from-literal=sso-client-secret=... --from-literal=session-secret="$(openssl rand -hex 32)"
```

```yaml
apiKeys:
  existingSecret: zs-api-keys
encryption:
  enabled: true
  existingSecret: zs-encryption
backups:
  enabled: true
  bucket: acme-jobs-backups
  region: eu-central-1
  credentials:
    existingSecret: zs-s3
publicUrl: https://jobs.example.com
slack:
  enabled: true
  existingSecret: zs-slack
  writeUsers: U012AB3CD
sso:
  enabled: true
  issuer: https://login.example.com
  clientId: z-strawberries
  roles: "@example.com=viewer; group:ops=operator"
  existingSecret: zs-sso
```

API keys and encryption keys are mounted as files (`ZSTRAWBERRIES_API_KEYS_FILE`,
`ZSTRAWBERRIES_ENCRYPTION_KEYS_FILE`), not environment variables. Keep a copy of the
encryption keys outside the cluster: without them, neither the volumes nor the backups can
be read. A change to the chart's own Secret restarts the pods (a checksum annotation); a
change to an existing Secret of yours needs `kubectl rollout restart statefulset/...`.

With API keys, the ServiceMonitor needs one to scrape `/metrics`. With `apiKeys.keys` it uses
the first one (key `metrics-key` of the chart's Secret); with an existing Secret, set
`serviceMonitor.bearerTokenSecret.name` and `.key`.

## Security

The pods run as user and group 10001 (non-root), with a read-only root file system (an
`emptyDir` at `/tmp` for the JVM and script workers), all capabilities dropped, no privilege
escalation, the `RuntimeDefault` seccomp profile, and no service account token. `fsGroup`
makes the volume writable for that user.

The repository's Dockerfile does not set a user, so the image itself would run as root; the
chart's `securityContext` overrides that. An existing volume first written by a container
running as root gets its group changed by `fsGroup` on the first start (`fsGroupChangePolicy:
OnRootMismatch`).

The Raft port (9090) has no authentication or encryption: add a NetworkPolicy that only lets
the pods of the release reach it. The HTTP port speaks plain HTTP: terminate TLS at the
Ingress.

## Testing the chart

```bash
helm lint deploy/helm/z-strawberries
helm template t deploy/helm/z-strawberries --set mode=cluster | kubeconform -strict -
helm test jobs -n jobs        # after an install: GET /readyz through the Service
```
