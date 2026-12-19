# Slack

z-strawberries can be a Slack app: a `/zs` command, answers to questions in plain language
(when someone mentions the app or writes to it directly), and buttons on alert messages
(Open in dashboard, Acknowledge, Retry failed, Pause queue). It talks to Slack over HTTPS
(the Events API, slash commands and interactivity); every request from Slack is checked with
the app's **signing secret**, so these three addresses need no API key:

| Path | Slack setting |
|---|---|
| `POST /slack/commands` | Slash command `/zs`, Request URL |
| `POST /slack/events` | Event Subscriptions, Request URL |
| `POST /slack/interactions` | Interactivity, Request URL |

They answer 404 while `ZSTRAWBERRIES_SLACK_SIGNING_SECRET` is not set, and 401 for a request
without a valid, fresh (5 minutes) signature.

Alert messages alone need no app: a Slack channel with an incoming webhook URL is enough
(see [alerts.md](alerts.md)). The app adds the buttons and the command.

## Commands

| Command | What it does |
|---|---|
| `/zs status [project]` | Queues with waiting, running and failed jobs, paused queues, open incidents |
| `/zs busy [project]` | What runs right now, longest first |
| `/zs alerts [project]` | Open incidents |
| `/zs retry <job id> [project]` | Run an ended job again (the first 8 characters of the id are enough) |
| `/zs pause <queue> [project]`, `/zs resume <queue> [project]` | Pause or resume a queue |
| `/zs ack <incident id> [project]` | Acknowledge an incident: no more messages for it |
| `/zs help` | The list above |
| `/zs <anything else>` | A question for the assistant, like `/zs what failed in payments in the last hour?` |

Mentions (`@z-strawberries why is the email queue slow?`) and direct messages are answered
in a thread, with the same commands and questions (this needs the bot token).

The project is the one named in the command, else the one of the channel
(`ZSTRAWBERRIES_SLACK_CHANNELS`), else `ZSTRAWBERRIES_SLACK_PROJECT` (`default`).

**Changes** (`retry`, `pause`, `resume`, and the Retry failed and Pause queue buttons) are
off unless the server runs with `ZSTRAWBERRIES_AI_WRITE=on`, and each one first shows what it
will do with **Confirm** and **Cancel** buttons; nothing happens until someone clicks
Confirm. `ZSTRAWBERRIES_SLACK_WRITE_USERS` limits changes to some Slack user ids. Acknowledge
is always allowed: it only silences messages.

**Questions** go to the built-in assistant ([ai.md](ai.md)): the same tools and the same
business context as the dashboard's Ask page and the MCP server. The quick answer is
"Looking into it"; the answer follows in the channel a few seconds later. A change the
assistant proposes comes with a Confirm button (in write mode). Without `ANTHROPIC_API_KEY`
on the server, the commands still work and questions are answered with how to set the key.

## Buttons on alert messages

When the app is set up (`ZSTRAWBERRIES_SLACK_SIGNING_SECRET`), alert messages sent to Slack
channels carry buttons:

| Button | What it does |
|---|---|
| Open in dashboard | Opens the page that shows the problem |
| Acknowledge | Acknowledges the incident (as "@user in Slack") |
| Retry failed | Runs the failed jobs of the incident's queue (and error code) again; only in write mode, with a confirmation dialog |
| Pause queue | Pauses the incident's queue; only in write mode, with a confirmation dialog |

## Setting up the app

1. At <https://api.slack.com/apps>, **Create New App**, **From a manifest**, pick the
   workspace and paste the manifest below, with `jobs.example.com` replaced by the address
   where Slack reaches your server (it must be HTTPS).
2. **Install to Workspace**. Copy the **Bot User OAuth Token** (`xoxb-...`, under OAuth &
   Permissions) and the **Signing Secret** (under Basic Information).
3. Start the server with:

   ```
   ZSTRAWBERRIES_SLACK_SIGNING_SECRET=...
   ZSTRAWBERRIES_SLACK_BOT_TOKEN=xoxb-...
   ZSTRAWBERRIES_PUBLIC_URL=https://jobs.example.com
   ANTHROPIC_API_KEY=...            # for questions; optional
   ZSTRAWBERRIES_AI_WRITE=on        # for changes from Slack; optional
   ```

4. Slack checks the Events Request URL when you save it; the server answers that check.
5. Invite the app to the channels where you want alerts (`/invite @z-strawberries`) and add a
   Slack channel on the Alerts page: either the channel's incoming webhook URL, or the bot
   token with the channel id.

### Manifest

```yaml
display_information:
  name: z-strawberries
  description: Jobs, queues and alerts of z-strawberries
features:
  bot_user:
    display_name: z-strawberries
    always_online: true
  slash_commands:
    - command: /zs
      url: https://jobs.example.com/slack/commands
      description: Status, busy jobs, alerts, retries, or a question
      usage_hint: "status | busy | alerts | retry <job> | <question>"
      should_escape: false
  app_home:
    messages_tab_enabled: true
    messages_tab_read_only_enabled: false
oauth_config:
  scopes:
    bot:
      - commands
      - chat:write
      - app_mentions:read
      - im:history
      - incoming-webhook
settings:
  event_subscriptions:
    request_url: https://jobs.example.com/slack/events
    bot_events:
      - app_mention
      - message.im
  interactivity:
    is_enabled: true
    request_url: https://jobs.example.com/slack/interactions
  org_deploy_enabled: false
  socket_mode_enabled: false
  token_rotation_enabled: false
```

### Scopes

| Scope | For |
|---|---|
| `commands` | The `/zs` command |
| `chat:write` | Answers to mentions and direct messages, and alert messages sent with the bot token |
| `app_mentions:read` | Seeing `@z-strawberries ...` in channels |
| `im:history` | Seeing direct messages to the app |
| `incoming-webhook` | Optional: lets the install create an incoming webhook URL for an alert channel |

## Environment variables

| Variable | Default | Meaning |
|---|---|---|
| `ZSTRAWBERRIES_SLACK_SIGNING_SECRET` | none | The app's signing secret. Without it the Slack routes answer 404 and alert messages have no buttons except the dashboard link |
| `ZSTRAWBERRIES_SLACK_BOT_TOKEN` | none | `xoxb-...`, to answer mentions and direct messages |
| `ZSTRAWBERRIES_SLACK_PROJECT` | `default` | The project commands and questions are about when none is named |
| `ZSTRAWBERRIES_SLACK_CHANNELS` | none | Channel to project, like `C0123ABCD=shop,C0456EFGH=billing` |
| `ZSTRAWBERRIES_SLACK_WRITE_USERS` | everyone; nobody with access control on | Slack user ids (comma separated) who may confirm changes and acknowledge incidents. With API keys or SSO on ([security.md](security.md)) an empty list lets nobody change anything from Slack |
| `ZSTRAWBERRIES_AI_WRITE` | `off` | `on` allows changes from Slack (and from the assistant), each with Confirm |
| `ZSTRAWBERRIES_PUBLIC_URL` | the server's address | The dashboard's address in links |
| `ZSTRAWBERRIES_SLACK_API_URL` | `https://slack.com/api` | Only for tests against a fake Slack |

## Notes

- Slack sends an event again when it got no answer within 3 seconds; repeats (the same
  `event_id`, or `X-Slack-Retry-Num`) are ignored, so a question is answered once.
- Messages from bots (including this app) are never answered.
- In a cluster any node can take Slack's requests: commands and buttons reach the project's
  leader like every other API call.
- The bot token, the signing secret and webhook URLs are never logged; failed calls to Slack
  are logged with them masked.
- With access control on, every change made from Slack (and every refused one) is in the
  audit log with the Slack user as actor (`slack:U012AB3CD`) and an action like
  `slack.retry_job`; see [security.md](security.md).
