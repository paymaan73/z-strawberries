# Security policy

## Reporting a vulnerability

Please do not open a public issue for security problems. Report them privately through
GitHub's "Report a vulnerability" button on the Security tab of this repository. You will
get an answer within a few working days.

## Deployment notes

- Turn on access control in every shared environment: set a server key
  (`ZSTRAWBERRIES_API_KEYS` or `ZSTRAWBERRIES_API_KEYS_FILE`) and, for people, SSO
  (`ZSTRAWBERRIES_SSO_ISSUER`). Without either, the API and the dashboard are open to anyone
  who can reach the port. The server's own keys are admin keys: keep them for emergencies
  and node-to-node calls, and give people and programs named keys or SSO roles (viewer,
  operator, admin, per organization or per project). See [docs/security.md](docs/security.md).
- Named API keys are shown once and stored as SHA-256 hashes. Revoke or rotate a leaked key
  at once; its uses are in the audit log.
- Serve the dashboard over https and set `ZSTRAWBERRIES_PUBLIC_URL=https://...` so session
  cookies are `Secure`. In a cluster with SSO, give every node the same
  `ZSTRAWBERRIES_SESSION_SECRET`.
- The audit log is hash chained: check it with `z-strawberries audit verify` and keep the
  head hash or regular exports outside the server to detect a rewrite of the whole log.
- Set `ZSTRAWBERRIES_TRUST_PROXY=on` only behind a proxy that sets `X-Forwarded-For`;
  otherwise clients could choose the address the audit log records.
- In cluster mode the Raft port (`host:raftPort` in `ZSTRAWBERRIES_CLUSTER`) has no
  authentication or encryption. Only the cluster nodes may reach it: keep it on a private
  network or restrict it with a firewall or security group.
- The server speaks plain HTTP. Terminate TLS in front of it so keys are not sent in clear.
- The `webhook` handler POSTs to the URLs given in job payloads. Only let trusted clients
  enqueue jobs.
- The data directory contains job payloads, API key hashes, the audit log and (when not set
  from the environment) the session key in `security/session.key`. Protect it like
  application data.
