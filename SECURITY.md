# Security policy

## Reporting a vulnerability

Please do not open a public issue for security problems. Report them privately through
GitHub's "Report a vulnerability" button on the Security tab of this repository. You will
get an answer within a few working days.

## Deployment notes

- The HTTP API and the dashboard have no built-in authentication. Run z-strawberries on a
  private network or behind a reverse proxy that handles authentication and TLS.
- The `webhook` handler POSTs to the URLs given in job payloads. Only let trusted clients
  enqueue jobs.
- The data directory contains job payloads. Protect it like application data.
