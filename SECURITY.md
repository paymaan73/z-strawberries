# Security policy

## Reporting a vulnerability

Please do not open a public issue for security problems. Report them privately through
GitHub's "Report a vulnerability" button on the Security tab of this repository. You will
get an answer within a few working days.

## Deployment notes

- Turn on API keys (`ZSTRAWBERRIES_API_KEYS` or `ZSTRAWBERRIES_API_KEYS_FILE`) in every
  shared environment. Without keys the API and the dashboard are open to anyone who can
  reach the port. Keys give full access; there are no per-key permissions.
- In cluster mode the Raft port (`host:raftPort` in `ZSTRAWBERRIES_CLUSTER`) has no
  authentication or encryption. Only the cluster nodes may reach it: keep it on a private
  network or restrict it with a firewall or security group.
- The server speaks plain HTTP. Terminate TLS in front of it so keys are not sent in clear.
- The `webhook` handler POSTs to the URLs given in job payloads. Only let trusted clients
  enqueue jobs.
- The data directory contains job payloads. Protect it like application data.
