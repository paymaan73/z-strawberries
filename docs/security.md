# Access control, audit log and SSO

z-strawberries can be run open (no keys, no SSO: everyone may do everything, as in earlier
versions), with the server's own API keys only, or with named API keys, roles, an audit log
and single sign-on for the dashboard. This page explains each part and how to set it up.

- [Roles](#roles)
- [API keys](#api-keys)
- [SSO login for the dashboard](#sso-login-for-the-dashboard)
- [The audit log](#the-audit-log)
- [In a cluster](#in-a-cluster)
- [Configuration](#configuration)
- [Threat model and limits](#threat-model-and-limits)

## Turning it on

Access control is on as soon as the server has at least one API key
(`ZSTRAWBERRIES_API_KEYS` or `ZSTRAWBERRIES_API_KEYS_FILE`) or SSO
(`ZSTRAWBERRIES_SSO_ISSUER`). Without either the server stays open, logs a warning at
startup, and named keys, SSO users and the audit log are not used.

```bash
export ZSTRAWBERRIES_API_KEYS="$(openssl rand -hex 32)"    # the server's own admin key
z-strawberries                                              # start the server
```

The server's own keys are admin keys for the whole organization. Use one to create named
keys for people and programs, then keep it for emergencies and for the command line on the
server itself.

## Roles

| Role | May |
|---|---|
| viewer | read everything it can see: jobs, queues, batches, topics, scripts, metrics, the cluster, `/events`, the assistant's status, alert rules, channels (secrets masked) and incidents, circuit breakers, payload schemas, a job's recorded calls and replays, error groups with their backtraces ([errors.md](errors.md)), the off-site backup status |
| operator | what a viewer may, and run jobs: enqueue, bulk enqueue, retry, stop, interrupt, force kill, delete, reschedule and run now; pause and resume queues; publish to topics; races and flows; quiet and resume the server; drain and undrain cluster nodes; acknowledge alert incidents; force, reset and configure circuit breakers ([circuit-breaker.md](circuit-breaker.md)); pin, edit and import payload schemas and set their mode ([schemas.md](schemas.md)); back up now (`POST /backups`); replay jobs, also with live calls, and promote a replay ([replay.md](replay.md)); resolve, ignore, reopen and retry error groups; confirm the assistant's changes; MCP write tools |
| admin | what an operator may, and manage: projects, script workers, topics and subscribers, migrations, backup download and restore, alert rules and channels (they hold webhook URLs, tokens and SMTP passwords; sending a test message too), webhook signing secrets ([rails.md](rails.md)), the console, the assistant's business context, API keys, SSO users, the audit settings and the audit log |
| worker | run the jobs of external queues as a pull worker ([workers.md](workers.md)): lease (`POST /workers/lease`), heartbeat, complete, fail and release (`POST /jobs/{id}/heartbeat`, `/complete`, `/fail`, `/release`), list the pull workers (`GET /workers`), and enqueue jobs (`POST /jobs`, audited), since a job often enqueues follow-ups. It reads no other job, queue or setting and changes nothing else. Operators and admins may do the same; viewers may only list the pull workers |

A grant is a role in the whole organization, or in one project (`operator:shop`). A
principal can have several grants; in each project it has its highest one (the worker role
counts as the lowest, and a viewer grant beside it does not take away what it allows: a
principal with `viewer:shop` and `worker:shop` may read the project and run its jobs). Some things
belong to the organization, not to a project, and need an organization grant: the system,
metrics, quiet mode, the cluster, the assistant and MCP, keys, users and the audit log. A
key that only has project grants sees only its projects in `GET /projects`, `GET /org` and
the dashboard's project list.

Every route of the server is in one permission table (`security/Permissions.scala`). The
server refuses to start if a route has no entry, and a test checks the same, so a new route
can not be added without deciding who may call it. An unknown route answers `404` before
any handler runs.

The console (`POST /console`, the dashboard's Console page) runs commands with the
server's own key, so it needs an admin. `POST /mcp` needs an organization viewer; a
`tools/call` of a write tool (retry, stop, cancel, quiet, pause, resume) needs an
organization operator.

The Slack app's routes (`/slack/commands`, `/slack/events`, `/slack/interactions`) are the
only public routes that act on jobs. Slack can not send an API key, so they are in the table
with their own kind, `Signed`: no key, but every request must carry a valid Slack signature
(`ZSTRAWBERRIES_SLACK_SIGNING_SECRET`), and the server refuses to start if a public route of
that kind has no entry. What a Slack user may change is decided by the Slack settings:
`ZSTRAWBERRIES_AI_WRITE=on` and `ZSTRAWBERRIES_SLACK_WRITE_USERS` (Slack user ids). With
access control on, an empty `ZSTRAWBERRIES_SLACK_WRITE_USERS` means nobody may change
anything from Slack (without access control it means everybody, as before); acknowledging
an incident from Slack needs the list too. Every change made from Slack, and every refused
one, is in the audit log with the Slack user as actor (`slack:U012AB3CD`, kind `slack`) and
an action such as `slack.retry_job`, `slack.pause_queue` or `slack.alerts.ack`.

`GET /auth/me` tells a caller who it is: name, kind (`key`, `env-key`, `user`), grants and
organization role.

## API keys

Named keys are created by an admin, in the dashboard (Admin page), with the command line or
with the API:

```bash
z-strawberries key create ci-deploy --grants operator:shop --expires-days 90
z-strawberries keys                               # list (never the tokens)
z-strawberries key rotate 1a2b3c4d5e6f --grace 3600
z-strawberries key revoke 1a2b3c4d5e6f --yes
```

```bash
curl -s -X POST localhost:8080/auth/keys -H "Authorization: Bearer $ADMIN_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"name":"ci-deploy","grants":[{"role":"Operator","project":"shop"}],"expiresInDays":90}'
```

- **Shown once.** The answer holds the token (`zsk_<id>_<secret>`, 32 random bytes from
  `SecureRandom`). It is never shown again: the server keeps only its SHA-256 hash, and
  compares hashes in constant time. A lost token can only be rotated.
- **Use** it like the server's keys: `Authorization: Bearer zsk_...`, or `ZSTRAWBERRIES_API_KEY`
  for the command line.
- **Rotate** (`POST /auth/keys/{id}/rotate`, `{"graceSeconds":3600}`) gives a new token for
  the same key, name and grants. Without a grace period the old token stops at once; with
  one (up to 7 days) both work until it ends, so clients can be moved without downtime.
- **Revoke** (`DELETE /auth/keys/{id}`) stops the key at once. Revoked keys stay listed, so
  the audit log's names keep their meaning.
- **Expiry** (`expiresInDays`, 1 to 3650) ends a key on its own.
- **The server's own keys** (`ZSTRAWBERRIES_API_KEYS`) keep working exactly as before, as
  admin keys. They are not listed and can not be revoked from the API; the audit log names
  them `env-key-<first 8 hex of their SHA-256>`, never the key itself.

| Method | Path | |
|---|---|---|
| GET | `/auth/me` | who the caller is (any signed-in caller) |
| GET | `/auth/config` | public: is SSO on, its button text, are keys needed |
| GET | `/auth/keys` | every named key, without tokens |
| POST | `/auth/keys` | create (`NewApiKey`: name, grants, expiresInDays); answers `key` and `token` once |
| GET | `/auth/keys/{id}` | one key |
| POST | `/auth/keys/{id}/rotate` | new token (`RotateApiKey`: graceSeconds) |
| DELETE | `/auth/keys/{id}` | revoke |
| GET | `/auth/users` | SSO users with grants or disabled |
| PUT | `/auth/users/{email}` | grants and `disabled` of one SSO user (`UserChange`) |
| DELETE | `/auth/users/{email}` | forget the user's grants (the role mapping still applies) |
| POST | `/auth/users/{email}/revoke-sessions` | end every session of the user, on every node |
| GET, PUT | `/auth/settings` | audit settings (`SecuritySettings`) |
| GET | `/audit` | query the audit log |
| GET | `/audit/verify` | check the hash chain |
| GET | `/audit/export` | every kept record as JSON lines |

All of them, except `/auth/me` and `/auth/config`, need an organization admin. Roles are
written `Viewer`, `Operator` and `Admin` in JSON, like the other enums of the API.

## SSO login for the dashboard

The dashboard can sign people in with any OpenID Connect provider (Google, Okta, Azure AD /
Entra ID, Keycloak, Auth0, Dex...). The server runs the authorization code flow with PKCE
(S256), a `state` and a `nonce`; it reads the provider's discovery document
(`<issuer>/.well-known/openid-configuration`), checks the ID token's signature against the
provider's keys (RS256/384/512, ES256/384; `none` and HMAC are refused), its issuer,
audience, `azp`, expiry, issue time (2 minutes of clock skew) and nonce, and refuses an
email the provider marks as not verified.

API keys keep working next to SSO, for programs and the command line. With SSO off nothing
changes.

### Setup

1. Register an application ("web" type, confidential client) at the provider with the
   redirect URL `https://<your server>/auth/callback`.
2. Set the variables:

```bash
ZSTRAWBERRIES_PUBLIC_URL=https://jobs.example.com      # how browsers reach the server
ZSTRAWBERRIES_SSO_ISSUER=https://login.example.com     # the provider's issuer URL
ZSTRAWBERRIES_SSO_CLIENT_ID=...
ZSTRAWBERRIES_SSO_CLIENT_SECRET_FILE=/run/secrets/zs-sso-secret
ZSTRAWBERRIES_SSO_NAME=Okta                            # the button: "Sign in with Okta"
ZSTRAWBERRIES_SSO_ROLES="@example.com=viewer; group:ops=operator; ana@example.com=admin"
```

3. Open the dashboard: it shows "Sign in with Okta" and, below, the API key form.

### Who gets which role

`ZSTRAWBERRIES_SSO_ROLES` is a list of `WHO=ROLE[:PROJECT]`, separated by `;` or new lines:

| WHO | matches |
|---|---|
| `ana@example.com` | that email address (any case) |
| `@example.com` | every address of that domain |
| `group:ops` | a member of group `ops` in the ID token's groups claim |

A person gets every grant that matches, plus the grants an admin gives them on the Admin
page (`PUT /auth/users/{email}`). Someone with no grant can not sign in (the login page
says so and the attempt is in the audit log). An admin can disable a user, which ends their
sessions at once, or end their sessions without disabling them.

### Providers

| Provider | Issuer | Notes |
|---|---|---|
| Google | `https://accounts.google.com` | Create an OAuth client of type "Web application" in the Google Cloud console. Google sends no groups: map by `@yourdomain.com` or by email. |
| Okta | `https://<org>.okta.com` (org server) or `https://<org>.okta.com/oauth2/default` | Create an "OIDC - Web Application". For groups, add a `groups` claim to the ID token (filter e.g. "Starts with: zs-") and add `groups` to `ZSTRAWBERRIES_SSO_SCOPES` if your claim needs that scope. |
| Azure AD / Entra ID | `https://login.microsoftonline.com/<tenant id>/v2.0` | Register an app (Web platform), create a client secret. Accounts without a mailbox have no `email` claim: set `ZSTRAWBERRIES_SSO_EMAIL_CLAIM=preferred_username`. Group claims hold group object ids: write `group:<object id>=operator`. |
| Keycloak | `https://<host>/realms/<realm>` | Create an OpenID Connect client with client authentication on. Add a "Group Membership" mapper named `groups` (full path off) to put groups in the ID token. |

The provider's token endpoint is called with HTTP Basic client authentication when the
provider supports it, otherwise with the secret in the form. A provider that supports PKCE
without a client secret (a public client) also works: leave the secret out.

### Sessions and cookies

- After the login the server sets `zs_session`: the session (email, groups, expiry),
  encrypted and signed with AES-256-GCM. It is `HttpOnly`, `SameSite=Lax`, `Path=/`, and
  `Secure` when `ZSTRAWBERRIES_PUBLIC_URL` is `https://...`. It ends after
  `ZSTRAWBERRIES_SESSION_HOURS` (default 8).
- Roles are not frozen in the cookie: every request looks up the current grants, so a
  changed mapping, a changed user, a disabled user or an ended session takes effect on the
  next request.
- **CSRF.** Every change made with a session (`POST`, `PUT`, `DELETE`) must send the
  `X-CSRF-Token` header with the value of the readable `zs_csrf` cookie (an HMAC of the
  session id). The dashboard does this; another site can not read the cookie. Calls with an
  API key in the `Authorization` header need no CSRF token.
- **Sign out** (`POST /auth/logout`, the dashboard's Sign out) ends the session on the
  server (on every node), clears the cookies and opens the provider's sign-out page when it
  has one.
- The session key comes from `ZSTRAWBERRIES_SESSION_SECRET` (at least 32 characters), or is
  generated once into `<data>/security/session.key` (readable by the server's user only).
  Changing it signs everyone out.
- The login itself (state, nonce, PKCE verifier, the page to return to) waits in an
  encrypted, `HttpOnly` cookie on `/auth` for 10 minutes. The return page must be a path on
  this server, so the login can not be used to redirect elsewhere.

## The audit log

With access control on, every change is written to an append-only audit log: who (key id,
email or server key), with which role, what (an action such as `jobs.retry`), on which
target (job id, queue, key id, email), in which project, the result (`ok`, `denied`,
`error`) and HTTP status, the client's address, the time, the node and the request id
(`X-Request-Id`, kept from the request or made up, and sent back in every answer). Refused
changes (`401`, `403`) are recorded too, as are SSO logins, failed logins and sign-outs.
Changes made from the Slack app are recorded by the app itself (see Roles). Key tokens,
session cookies and request bodies are never recorded.

A pull worker's lease, heartbeat, complete, fail and release are not recorded either: a lease call
runs every few seconds per worker, and each job's timeline records every lease, report and
expiry already ([workers.md](workers.md#access)).

Reads are not recorded unless `auditReads` is turned on (Admin page, `access settings
--audit-reads on` or `PUT /auth/settings`). A backup download and an audit export are
always recorded.

```bash
z-strawberries audit --actor ana@example.com --since 2026-12-01
z-strawberries audit --action jobs. --result denied           # an action ending in . is a prefix
z-strawberries audit export --out audit.jsonl
z-strawberries audit verify                                   # the server's copy
z-strawberries audit verify --file audit.jsonl                # an export, offline
```

`GET /audit` takes `actor`, `action`, `project`, `result`, `from`, `to` (epoch millis), `q`
(text in any field), `before` (a sequence number, for the next page) and `limit` (up to
1000), and answers the newest records first.

### Tamper evidence

Each record carries `prevHash` and `hash` = SHA-256 of the previous hash and the record's
fields. Changing, removing or reordering a record breaks the chain from that record on.
`GET /audit/verify` (and the Audit page, on top) checks the whole kept chain and names the
first broken record; the server also checks it at every start and logs an error if it is
broken. An export verifies on its own with `audit verify --file`.

The chain shows changes made by someone who can write the data directory but does not
rewrite every hash after the change. Someone who can rewrite the whole file can also
recompute the chain: to detect that, keep the head hash (shown by `audit verify`)
elsewhere from time to time, or ship exports to a write-once store. In a cluster every
node keeps a copy, so one changed node does not match the others.

### Retention

Records older than `auditRetentionDays` (default 90) and beyond `auditMaxRecords` (default
100000) are dropped, oldest first. The hash of the last dropped record is kept as the
anchor, so the rest still verifies.

## In a cluster

API keys, SSO users, settings, ended sessions and the audit log are replicated through the
meta Raft group (the group that holds the project list): a key created, rotated or revoked
on any node works the same on every node as soon as the call returns, and every node has
the same audit chain. These changes need cluster protocol version 6: while some node runs
an older build, creating keys or users answers `409` and audit records wait in memory on
the node that made them (they are lost if that node restarts before the upgrade ends).

- The server's own key is still the key nodes use to call each other; it must be the same
  on every node.
- With SSO on, every node needs the same `ZSTRAWBERRIES_SESSION_SECRET` (so a session works
  on whichever node the load balancer picks) and a server key; the server refuses to start
  without them.
- A request a node forwards to another node is audited once, by the node that received it.
- With encryption at rest on ([encryption.md](encryption.md)), these changes and the access
  control part of the meta group's snapshots are encrypted once every node runs protocol
  version 7. On a single server the files in `<data dir>/security` (`state.json`,
  `changes.log`, `session.key`) are encrypted line by line, like the job log.

## Configuration

| Variable | Default | Description |
|---|---|---|
| `ZSTRAWBERRIES_API_KEYS`, `ZSTRAWBERRIES_API_KEYS_FILE` | (none) | the server's own keys: admin keys, and the key nodes use to call each other |
| `ZSTRAWBERRIES_PUBLIC_URL` | `http://localhost:<port>` | how browsers reach the server; `https://...` makes cookies `Secure`; the default redirect URL is `<public url>/auth/callback` |
| `ZSTRAWBERRIES_SSO_ISSUER` | (none: SSO off) | the provider's issuer URL (https, or http on localhost) |
| `ZSTRAWBERRIES_SSO_CLIENT_ID` | (none) | the application's client id |
| `ZSTRAWBERRIES_SSO_CLIENT_SECRET`, `..._FILE` | (none) | the client secret; never logged |
| `ZSTRAWBERRIES_SSO_REDIRECT_URL` | `<public url>/auth/callback` | the redirect URL registered at the provider |
| `ZSTRAWBERRIES_SSO_SCOPES` | `openid email profile` | scopes asked for |
| `ZSTRAWBERRIES_SSO_NAME` | `SSO` | the provider's name on the sign-in button |
| `ZSTRAWBERRIES_SSO_ROLES` | (none) | `WHO=ROLE[:PROJECT]` entries, see above |
| `ZSTRAWBERRIES_SSO_GROUPS_CLAIM` | `groups` | the ID token claim with the groups |
| `ZSTRAWBERRIES_SSO_EMAIL_CLAIM` | `email` | the ID token claim with the email |
| `ZSTRAWBERRIES_SESSION_SECRET`, `..._FILE` | generated into `<data>/security/session.key` | the key of session cookies, at least 32 characters; the same on every node of a cluster |
| `ZSTRAWBERRIES_SESSION_HOURS` | `8` | how long a session lasts (1 to 720) |
| `ZSTRAWBERRIES_TRUST_PROXY` | `off` | `on` takes the client address from `X-Forwarded-For` (only behind a proxy that sets it) |

The audit settings (`auditReads`, `auditRetentionDays`, `auditMaxRecords`) are changed at
run time by an admin and kept with the keys. On a single server, keys, users, settings and
the audit log live in `<data>/security/` (`state.json` and `changes.log`, written with
fsync); back this directory up with the rest of the data directory.

## Threat model and limits

- **What it protects against:** callers without a valid key or session; a key or person
  doing more than their role allows, or acting outside their projects; cross-site request
  forgery against signed-in dashboard users; stolen session cookies being changed or
  forged; login responses being replayed or injected (state, nonce, PKCE); silent changes
  of the audit log by someone who does not rewrite every following hash.
- **What it does not:** an attacker with the server's own key, the session secret, or
  write access to the data directory and the binary; a compromised identity provider; TLS
  (terminate it in front of the server, otherwise keys and cookies travel in clear text);
  the Raft port, which still has no authentication (keep it on a private network).
- **Leaked token:** revoke or rotate the key; every use of it is in the audit log under its
  key id.
- **Viewers see payloads.** Job payloads, errors and timelines are visible to every viewer
  of the project. Do not put secrets in payloads.
- **Script workers** run code with the server's rights; only admins may create them, and
  operators may run them as jobs.
