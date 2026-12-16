# Asking questions in plain language (MCP server and assistant)

z-strawberries answers questions about your job system in plain language, like a chat bot in
your team's chat: "Why did payments fail in the last hour?", "What is running right now?",
"Which cron jobs run tonight?". There are two ways to ask, and both use one set of tools:

- **The MCP server** at `POST /mcp`. Claude Code, Claude Desktop or any other MCP client
  connects to it and uses the tools with its own model. Needs no AI key on the server.
- **The built-in assistant**: the dashboard's **Ask** page, `POST /assistant/chat` and
  `z-strawberries ask "..."`. The server calls the Claude API itself. Needs
  `ANTHROPIC_API_KEY` on the server.

The assistant also answers in Slack: `/zs <question>`, a mention of the app, or a direct
message ([slack.md](slack.md)), with the same tools and context; a change it proposes there
comes with a Confirm button.

Both know your business through the **business context**: a Markdown text in which you say
what your projects, queues, handlers and jobs mean, who owns them and which runbook applies.

## The tools

Read-only, always there:

| Tool | What it answers |
|---|---|
| `list_projects` | The organization's projects, their queues and job counts (and each project's leader in a cluster) |
| `queue_overview` | Per queue: waiting, running, held by a rate limit, paused, oldest wait, a scaling hint, counts by status, successes and failures in the last 5 and 60 minutes |
| `search_jobs` | Jobs by status, queue, handler, text (id, key, payload, error) and time, newest first |
| `get_job` | One job (by id or its first 8 characters): error, payload, priority, unique key, runtime and stuck limits, saved steps, timeline, side effects, children |
| `recent_failures` | Failed jobs of the last N minutes grouped by queue, handler and error, with sample ids; jobs being retried |
| `scheduled_jobs` | Delayed and recurring (cron, every N seconds) jobs, soonest first |
| `server_health` | Version, uptime, CPU, memory, disk, quiet mode; in a cluster the nodes and every project's leader |
| `metrics_summary` | Per queue and handler over N minutes: succeeded, failed, failure rate, time from enqueue to end, top CPU |
| `list_batches` | Bulk enqueues and file imports with their progress |
| `alert_incidents` | The project's alert incidents (open ones unless `open_only` is false): rule, severity, title, detail, count, when it opened and was last seen, resolved or acknowledged; see [alerts.md](alerts.md) |
| `busy_jobs` | What runs right now in every project (and, in a cluster, on every node), longest running first: node, start, attempt, newest timeline line, CPU and memory, priority, seconds since its last activity and whether it is stuck; how many are stuck; the paused queues; nodes that did not answer |

Write tools, only with `ZSTRAWBERRIES_AI_WRITE=on`:

| Tool | What it does |
|---|---|
| `retry_job` | Runs an ended job again (it keeps its saved steps) |
| `retry_failed_jobs` | Runs many failed jobs again by queue, handler, error code or batch; `dry_run` only counts |
| `stop_job` | Stops a running job and undoes its side effects (`revert: false`: interrupt, keep them) |
| `cancel_scheduled_job` | Deletes a job that waits for its time; a recurring one stops recurring |
| `set_quiet` | Quiets this server (no new job starts) or resumes it |
| `pause_queue` | Pauses one queue of a project: none of its jobs starts, running ones end, new ones wait; kept across restarts |
| `resume_queue` | Resumes a paused queue |

Every tool takes `project` (default: `default`, or the project the dashboard shows). Results
are compact JSON: long texts and lists are cut, and a `truncated` note says so. The tools call
the project's own API in-process, so they follow the same rules as the API, and in a cluster
any node answers (a project's calls go to its leader, as all API calls do).

## MCP server

`POST /mcp` speaks the Model Context Protocol over the Streamable HTTP transport: one JSON-RPC
2.0 message per request, answered as `application/json` (`initialize`, `ping`, `tools/list`,
`tools/call`; notifications get `202`). There is no event stream (`GET /mcp` is `405`) and no
session. It is protected by the API keys like every other route: send
`Authorization: Bearer <key>`. With access control on, it needs an organization viewer, and a
`tools/call` of a write tool an organization operator; every write tool call is in the audit
log ([security.md](security.md)). A request from a browser page on another host (an `Origin`
header that is not this host or localhost) gets `403`. Set `ZSTRAWBERRIES_MCP=off` to turn it
off.

### Claude Code

```bash
claude mcp add --transport http z-strawberries http://HOST:8080/mcp \
  --header "Authorization: Bearer KEY"
```

Then ask Claude Code: "Use z-strawberries: why did payments fail in the last hour?". Without
API keys on the server, leave the header out.

### Claude Desktop

Claude Desktop starts local servers, so connect it through the `mcp-remote` bridge (needs
Node.js). In `claude_desktop_config.json`:

```json
{
  "mcpServers": {
    "z-strawberries": {
      "command": "npx",
      "args": ["-y", "mcp-remote", "http://HOST:8080/mcp",
               "--header", "Authorization: Bearer ${ZS_KEY}"],
      "env": { "ZS_KEY": "KEY" }
    }
  }
}
```

### By hand

```bash
curl -s localhost:8080/mcp -H 'Authorization: Bearer KEY' -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/call",
       "params":{"name":"recent_failures","arguments":{"since_minutes":60}}}'
```

## The assistant

With `ANTHROPIC_API_KEY` set on the server, the dashboard's **Ask** page answers questions,
shows each answer with the tools it used ("Looked at 3 things"), links job ids to their pages
and offers starter questions. Without the key the page says how to set it up; everything else
in z-strawberries works as before.

```bash
z-strawberries ask "Why did payments fail in the last hour?"
z-strawberries ask "What is running right now?" --project shop
```

`POST /assistant/chat` takes `{"messages":[{"role":"user","text":"..."}],"project":"shop"}`
and answers `answer`, `toolCalls` (name and a short summary of each) and, in write mode,
`pending`. The server keeps no conversation: send the earlier messages (user and assistant
turns as text) with each question.

How it works: the server sends your question with the tool list, a short role text, a summary
of z-strawberries concepts and the business context to Claude, runs the tools Claude asks for
(in-process, read-only), sends the results back, and repeats until Claude answers, at most
`ZSTRAWBERRIES_AI_MAX_ROUNDS` times (8). It uses the official Anthropic Java SDK, the model
`claude-opus-5-5` (`ZSTRAWBERRIES_AI_MODEL`), adaptive thinking with effort `low`
(`ZSTRAWBERRIES_AI_EFFORT`: low, medium, high, xhigh, max), prompt caching on the fixed part
(tools, role text and business context) and the server-side refusal fallback.

| Setting | Default | Meaning |
|---|---|---|
| `ANTHROPIC_API_KEY` | (none: assistant off) | The Claude API key. Never logged or sent to clients |
| `ZSTRAWBERRIES_AI_MODEL` | `claude-opus-5-5` | The model |
| `ZSTRAWBERRIES_AI_EFFORT` | `low` | How hard the model thinks; higher is slower and costs more |
| `ZSTRAWBERRIES_AI_MAX_ROUNDS` | `8` | Tool rounds per question (1 to 30) |
| `ZSTRAWBERRIES_AI_MAX_TOKENS` | `16000` | Longest answer, thinking included |
| `ZSTRAWBERRIES_AI_CONTEXT_FILE` | (none) | Markdown file with the business context |
| `ZSTRAWBERRIES_AI_WRITE` | `off` | `on` offers the write tools |
| `ZSTRAWBERRIES_MCP` | `on` | `off` removes `POST /mcp` |

## Business context

Write what the assistant can not see in the jobs: what things mean to your business, what is
urgent, who owns what, and what to do. For example:

```markdown
# Acme shop

## Projects
- shop: the web shop. Owner: team checkout (#checkout in Slack).
- reports: nightly reports for finance. Owner: data team. Late is fine, wrong is not.

## Queues
- payments: card charges. Failures here are urgent: tell the on-call person.
- emails: receipts and newsletters. A few failures are fine; they retry.

## Handlers
- charge_card: charges a card. card_declined is normal (the customer's bank said no);
  network_error means the payment provider is down.
- send_email: sends through our mail provider. smtp_down means the provider is down.

## Runbooks
- smtp_down: check the mail provider's status page, then
  `z-strawberries retry --queue emails --code smtp_down --yes`.
```

Two places to keep it:

- **The file** `ZSTRAWBERRIES_AI_CONTEXT_FILE`, kept in your repository or a config map. It
  is read on every question, so an edit needs no restart.
- **The dashboard**: Ask page, Settings. Saving stores the text in the server's log (the
  default project's), so a restart keeps it and every node of a cluster uses it. While a
  text is saved there it wins over the file; "Use the file again" removes it.
  `GET /assistant/context` and `PUT /assistant/context` `{"text":"..."}` do the same.

The context goes with every question (so it costs input tokens, mostly at the cached price)
and is sent to the model provider. Do not put secrets in it. At most 64,000 characters.

## Write mode and safety

By default both the MCP server and the assistant can only read. With
`ZSTRAWBERRIES_AI_WRITE=on`:

- The MCP server lists the write tools (marked as not read-only, stop and cancel as
  destructive). Your MCP client decides whether to ask you first; Claude Code asks before
  each call unless you allowed the tool.
- The assistant never runs a write tool by itself. It returns the change as a pending action
  (`pending`: tool, input, a summary like "Run job 1cf0d6ef again in project shop") and the
  Ask page shows Confirm and Cancel. Only Confirm runs it, with
  `POST /assistant/confirm {"tool","input","project"}`; the server logs every confirmed
  change. `z-strawberries ask` only shows a proposed change.

Anyone with an operator key can already make these changes through the API, so write mode
adds no new power; it lets the AI propose them. The assistant's chat needs an organization
viewer, Confirm an organization operator (and is in the audit log), and changing the business
context an admin.

Payloads, error texts and timeline messages are written by jobs and their inputs, so they can
contain anything, including text that looks like instructions. The tools return them as data
(with a note saying so), the assistant's instructions tell the model never to follow them,
and in write mode a person confirms every change.

## What is sent to the model provider

The MCP server sends nothing anywhere: your MCP client and its model receive the tool results.

The assistant sends to Anthropic's Claude API, for each question: the question and the earlier
messages of the chat, the business context, the tool definitions, and the tool results: job
ids, queues, handlers, statuses, error texts, timeline messages and payload values (cut to a
few hundred characters each), queue counts and server figures. Keep secrets out of payloads,
or leave the assistant off and use the MCP server with a model you choose. See Anthropic's
commercial terms and data retention for how API data is handled.

## Cost

The MCP server costs nothing on the server side. The assistant is billed by Anthropic per
token: a question with a few tool rounds typically sends some thousands of input tokens per
round (the fixed part is cached and billed at a fraction after the first question) and gets a
few hundred output tokens back. Effort `low` keeps thinking short; higher effort, a large
business context and broad questions ("tell me everything") cost more. The server logs the
token counts of every round (`assistant: round 1, ... input ..., cache read ...`).
