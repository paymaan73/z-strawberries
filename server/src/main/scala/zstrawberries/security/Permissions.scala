// The one table that says what every route needs: the role, where the role must be held
// (the organization, the request's project, anywhere) and whether the call is audited. A
// request that matches no entry is refused, so a new route stays closed until it is added
// here; Access checks at start that every served route has an entry, and a test does too.
package zstrawberries.security

import zio.http.{Method, Request, Routes}
import zstrawberries.api.ProjectRoutes
import zstrawberries.model.Role
import zstrawberries.model.Role.*

/** Where a role must be held. */
enum Reach:
  case Public   // no sign-in needed (served outside the access check)
  case Signed   // no sign-in; the route checks the sender's signature itself (served outside)
  case SignedIn // any principal, whatever its grants (who am I, sign out)
  case Anywhere // the role in the organization or in any project; answers are filtered
  case Org      // the role in the whole organization
  case Project  // the role in the project the request is for

/** `also`: a second role that is enough on its own (GET /workers: viewers and workers). */
final case class Need(role: Role, scope: Reach, action: String, audit: Boolean,
    also: Option[Role] = None):
  def roles: List[Role] = role :: also.toList

final case class Rule(method: String, pattern: String, need: Need):
  val segments: List[String] = Permissions.split(pattern)

/** A request matched against the table. `project` is set for project scoped calls. */
final case class Decision(need: Need, project: Option[String], target: String)

object Permissions:
  private def r(spec: String, role: Role, scope: Reach, action: String,
      audit: Option[Boolean] = None, also: Option[Role] = None): Rule =
    val (method, path) = spec.span(_ != ' ')
    Rule(method, path.trim, Need(role, scope, action, audit.getOrElse(method != "GET"), also))

  val mcpAction = "mcp.call"

  private val V = Viewer
  private val O = Operator
  private val A = Admin
  private val W = Worker
  import Reach.*

  /** Routes of the organization and of this node, matched against the whole path. */
  val org: List[Rule] = List(
    // Public: probes, docs, the dashboard's files and the SSO login (no principal needed).
    r("GET /livez", V, Public, "health.live"),
    r("GET /readyz", V, Public, "health.ready"),
    r("GET /openapi.json", V, Public, "docs.openapi"),
    r("GET /docs", V, Public, "docs.page"),
    r("GET /reference.css", V, Public, "docs.files"),
    r("GET /reference.js", V, Public, "docs.files"),
    r("GET /", V, Public, "dashboard.files"),
    r("GET /favicon.ico", V, Public, "dashboard.files"),
    r("GET /icon.svg", V, Public, "dashboard.files"),
    r("GET /dashboard.css", V, Public, "dashboard.files"),
    r("GET /ask.css", V, Public, "dashboard.files"),
    r("GET /security.css", V, Public, "dashboard.files"),
    r("GET /alerts.css", V, Public, "dashboard.files"),
    r("GET /dashboard.js", V, Public, "dashboard.files"),
    r("GET /auth/config", V, Public, "auth.config"),
    r("GET /auth/login", V, Public, "auth.login"),
    r("GET /auth/callback", V, Public, "auth.callback"),
    r("POST /auth/logout", V, Public, "auth.logout", Some(false)), // audits itself
    r("POST /fake/...", V, Public, "demo.fake", Some(false)),
    r("GET /fake/...", V, Public, "demo.fake"),
    // The Slack app: no API key (Slack can not send one), but every request must carry a
    // valid Slack signature (SlackRoutes refuses it otherwise). Changes it makes are allowed
    // by the Slack settings (write mode, ZSTRAWBERRIES_SLACK_WRITE_USERS) and audited by the
    // Slack app itself, with the Slack user as actor (docs/security.md).
    r("POST /slack/commands", V, Signed, "slack.command", Some(false)),
    r("POST /slack/events", V, Signed, "slack.event", Some(false)),
    r("POST /slack/interactions", V, Signed, "slack.interaction", Some(false)),
    // Who am I.
    r("GET /auth/me", V, SignedIn, "auth.me"),
    // The organization and its projects; lists are filtered to the projects one may see.
    r("GET /org", V, Anywhere, "org.read"),
    r("GET /projects", V, Anywhere, "projects.list"),
    r("POST /projects", A, Org, "projects.create"),
    r("GET /projects/{project}", V, Project, "projects.read"),
    r("PUT /projects/{project}", A, Project, "projects.update"),
    r("DELETE /projects/{project}", A, Project, "projects.delete"),
    // This node.
    r("GET /system", V, Anywhere, "system.read"),
    r("GET /busy", V, Anywhere, "busy.read"),
    r("GET /quiet", V, Anywhere, "quiet.read"),
    r("POST /quiet", O, Org, "quiet.on"),
    r("POST /resume", O, Org, "quiet.off"),
    r("GET /metrics", V, Org, "metrics.read"),
    // Off-site backups (docs/backups.md): the status holds no credentials; backing up now
    // only copies data out to the configured bucket. Their settings are in the environment.
    r("GET /backups", V, Org, "backups.status"),
    r("POST /backups", O, Org, "backups.now"),
    // The cluster.
    r("GET /cluster", V, Org, "cluster.read"),
    r("GET /cluster/overview", V, Org, "cluster.read"),
    r("GET /cluster/nodes/{id}", V, Org, "cluster.node"),
    r("POST /cluster/nodes/{id}/drain", O, Org, "cluster.drain"),
    r("POST /cluster/nodes/{id}/undrain", O, Org, "cluster.undrain"),
    // The assistant and the MCP server act on every project, so they need an org role.
    // POST /mcp needs operator for write tools (Access reads the JSON-RPC call).
    r("GET /assistant/status", V, Org, "assistant.status"),
    r("POST /assistant/chat", V, Org, "assistant.chat", Some(false)),
    r("POST /assistant/confirm", O, Org, "assistant.confirm"),
    r("GET /assistant/context", V, Org, "assistant.context.read"),
    r("PUT /assistant/context", A, Org, "assistant.context.update"),
    r("POST /mcp", V, Org, mcpAction, Some(false)),
    r("GET /mcp", V, Org, "mcp.stream"),
    r("DELETE /mcp", V, Org, "mcp.end", Some(false)),
    // Access control and audit.
    r("GET /auth/keys", A, Org, "keys.list"),
    r("POST /auth/keys", A, Org, "keys.create"),
    r("GET /auth/keys/{id}", A, Org, "keys.read"),
    r("POST /auth/keys/{id}/rotate", A, Org, "keys.rotate"),
    r("DELETE /auth/keys/{id}", A, Org, "keys.revoke"),
    r("GET /auth/users", A, Org, "users.list"),
    r("PUT /auth/users/{email}", A, Org, "users.update"),
    r("DELETE /auth/users/{email}", A, Org, "users.remove"),
    r("POST /auth/users/{email}/revoke-sessions", A, Org, "users.revoke-sessions"),
    r("GET /auth/settings", A, Org, "settings.read"),
    r("PUT /auth/settings", A, Org, "settings.update"),
    r("GET /audit", A, Org, "audit.read", Some(false)),
    r("GET /audit/export", A, Org, "audit.export", Some(true)),
    r("GET /audit/verify", A, Org, "audit.verify", Some(false))
  )

  /** Routes of one project, matched against the path inside the project. */
  val project: List[Rule] = List(
    // A pull worker's job often enqueues follow-ups (ActiveJob perform_later inside a job):
    // the worker role may enqueue in its project too (docs/security.md).
    r("POST /jobs", O, Project, "jobs.enqueue", also = Some(W)),
    r("GET /jobs", V, Project, "jobs.list"),
    r("POST /jobs/bulk", O, Project, "jobs.enqueue-bulk"),
    r("POST /jobs/retry", O, Project, "jobs.retry-many"),
    r("GET /jobs/{id}", V, Project, "jobs.read"),
    r("DELETE /jobs/{id}", O, Project, "jobs.delete"),
    r("POST /jobs/{id}/stop", O, Project, "jobs.stop"),
    r("POST /jobs/{id}/interrupt", O, Project, "jobs.interrupt"),
    r("POST /jobs/{id}/reschedule", O, Project, "jobs.reschedule"),
    r("POST /jobs/{id}/run-now", O, Project, "jobs.run-now"),
    r("POST /jobs/{id}/retry", O, Project, "jobs.retry"),
    r("POST /jobs/{id}/kill", O, Project, "jobs.kill"),
    // Replays (docs/replay.md): replaying runs the handler (in a sandbox), so it needs
    // operator, as does allowLive in its body (operators may run jobs for real anyway);
    // results and recorded calls show what the job read and sent, like its payload.
    r("POST /jobs/{id}/replays", O, Project, "jobs.replay"),
    r("GET /jobs/{id}/replays", V, Project, "jobs.replays"),
    r("GET /jobs/{id}/replays/{replayId}", V, Project, "jobs.replay-read"),
    r("POST /jobs/{id}/replays/{replayId}/promote", O, Project, "jobs.replay-promote"),
    r("GET /jobs/{id}/calls", V, Project, "jobs.calls"),
    // Uploads for stream_import (docs/stream-imports.md): whoever may enqueue may send, list
    // and remove them; the rejected rows of a job are read like the job itself.
    r("POST /files", O, Project, "files.upload", also = Some(W)),
    r("GET /files", O, Project, "files.list", also = Some(W)),
    r("DELETE /files/{id}", O, Project, "files.delete", also = Some(W)),
    r("GET /jobs/{id}/rejects", V, Project, "jobs.rejects"),
    r("GET /usage", V, Project, "usage.read"),
    r("GET /batches", V, Project, "batches.list"),
    r("GET /batches/{id}", V, Project, "batches.read"),
    r("POST /batches/{id}/retry", O, Project, "batches.retry"),
    r("GET /queues", V, Project, "queues.list"),
    r("POST /queues/{name}/pause", O, Project, "queues.pause"),
    r("POST /queues/{name}/resume", O, Project, "queues.resume"),
    r("GET /handlers", V, Project, "handlers.list"),
    // Script workers run code on the server: managing and testing them is for admins.
    r("GET /scripts", V, Project, "scripts.list"),
    r("GET /scripts/{name}", V, Project, "scripts.read"),
    r("POST /scripts", A, Project, "scripts.create"),
    r("PUT /scripts/{name}", A, Project, "scripts.update"),
    r("DELETE /scripts/{name}", A, Project, "scripts.delete"),
    r("POST /scripts/{name}/test", A, Project, "scripts.test"),
    // Copying jobs in connects to any Redis the caller names.
    r("GET /migrate/layouts", V, Project, "migrate.layouts"),
    r("POST /migrate/scan", A, Project, "migrate.scan"),
    r("POST /migrate", A, Project, "migrate.run"),
    r("GET /topics", V, Project, "topics.list"),
    r("GET /topics/{name}", V, Project, "topics.read"),
    r("POST /topics", A, Project, "topics.create"),
    r("PUT /topics/{name}", A, Project, "topics.update"),
    r("DELETE /topics/{name}", A, Project, "topics.delete"),
    r("POST /topics/{name}/subscribers", A, Project, "topics.subscribe"),
    r("PUT /topics/{name}/subscribers/{sub}", A, Project, "topics.resubscribe"),
    r("DELETE /topics/{name}/subscribers/{sub}", A, Project, "topics.unsubscribe"),
    r("POST /topics/{name}/publish", O, Project, "topics.publish"),
    r("POST /races", O, Project, "races.start"),
    r("POST /flows", O, Project, "flows.start"),
    // A backup holds every payload; a restore replaces everything.
    r("GET /backup", A, Project, "backup.download", Some(true)),
    r("POST /restore", A, Project, "backup.restore"),
    // Error groups (docs/errors.md): reading is for viewers (messages and backtraces are
    // redacted); resolving, ignoring, reopening and running the failed jobs again are for
    // operators. Webhook signing secrets are for admins; the list shows their last 4 only.
    r("GET /errors", V, Project, "errors.list"),
    r("GET /errors/{errorId}", V, Project, "errors.read"),
    r("POST /errors/{errorId}/resolve", O, Project, "errors.resolve"),
    r("POST /errors/{errorId}/ignore", O, Project, "errors.ignore"),
    r("POST /errors/{errorId}/reopen", O, Project, "errors.reopen"),
    r("POST /errors/{errorId}/retry", O, Project, "errors.retry"),
    r("GET /webhooks/secrets", A, Project, "webhooks.secrets-list"),
    r("POST /webhooks/secrets", A, Project, "webhooks.secret-add"),
    r("DELETE /webhooks/secrets/{secretId}", A, Project, "webhooks.secret-remove"),
    r("GET /events", V, Project, "events.watch"),
    // Alerts: reading and acknowledging incidents is everyday work; rules and channels (which
    // hold webhook URLs, tokens and SMTP passwords) are for admins.
    r("GET /alerts", V, Project, "alerts.read"),
    r("GET /alerts/incidents", V, Project, "alerts.incidents"),
    r("GET /alerts/incidents/{incidentId}", V, Project, "alerts.incident"),
    r("POST /alerts/incidents/{incidentId}/ack", O, Project, "alerts.ack"),
    r("POST /alerts/rules", A, Project, "alerts.rule-create"),
    r("PUT /alerts/rules/{ruleId}", A, Project, "alerts.rule-update"),
    r("DELETE /alerts/rules/{ruleId}", A, Project, "alerts.rule-delete"),
    r("PUT /alerts/channels/{channelName}", A, Project, "alerts.channel-save"),
    r("DELETE /alerts/channels/{channelName}", A, Project, "alerts.channel-delete"),
    r("POST /alerts/channels/{channelName}/test", A, Project, "alerts.channel-test"),
    // Circuit breakers per downstream host: reading is everyday work; forcing a state and
    // changing the settings hold or release jobs, so they need an operator.
    r("GET /circuits", V, Project, "circuits.list"),
    r("GET /circuits/{host}", V, Project, "circuits.read"),
    r("PUT /circuits/settings", O, Project, "circuits.settings"),
    r("PUT /circuits/{host}/settings", O, Project, "circuits.host-settings"),
    r("DELETE /circuits/{host}/settings", O, Project, "circuits.host-settings-remove"),
    r("POST /circuits/{host}/open", O, Project, "circuits.open"),
    r("POST /circuits/{host}/close", O, Project, "circuits.close"),
    r("POST /circuits/{host}/reset", O, Project, "circuits.reset"),
    // Payload schemas (docs/schemas.md): reading is for viewers; pinning, editing, importing
    // and the mode (which can refuse enqueues) are for operators. No payload values in them.
    r("GET /schemas", V, Project, "schemas.list"),
    r("GET /schemas/{handler}", V, Project, "schemas.read"),
    r("GET /schemas/{handler}/history", V, Project, "schemas.history"),
    r("GET /schemas/{handler}/export", V, Project, "schemas.export"),
    r("PUT /schemas/{handler}", O, Project, "schemas.edit"),
    r("POST /schemas/{handler}/import", O, Project, "schemas.import"),
    r("POST /schemas/{handler}/pin", O, Project, "schemas.pin"),
    r("POST /schemas/{handler}/unpin", O, Project, "schemas.unpin"),
    r("PUT /schemas/{handler}/settings", O, Project, "schemas.settings"),
    r("DELETE /schemas/{handler}/settings", O, Project, "schemas.settings-reset"),
    // The console runs commands with the server's own key, so only admins may use it.
    r("POST /console", A, Project, "console.run"),
    // Pull workers (docs/workers.md): the worker role (and operators and admins) lease and
    // run the jobs of external queues. A lease call waits up to 30 s and runs all the time,
    // and complete, fail and release come once per job, like a job the server runs itself: none of
    // them is audited. The job's own timeline records every lease, report and expiry.
    r("POST /workers/lease", W, Project, "workers.lease", Some(false)),
    r("POST /jobs/{id}/heartbeat", W, Project, "jobs.heartbeat", Some(false)),
    r("POST /jobs/{id}/complete", W, Project, "jobs.complete", Some(false)),
    r("POST /jobs/{id}/fail", W, Project, "jobs.fail", Some(false)),
    r("POST /jobs/{id}/release", W, Project, "jobs.release", Some(false)),
    r("GET /workers", V, Project, "workers.list", also = Some(W))
  )

  def split(path: String): List[String] = path.split('/').toList.filter(_.nonEmpty)

  private def methodOf(m: Method): String = if m == Method.HEAD then "GET" else m.toString

  /** The rule a method and path match, with the values of its {variables}. */
  def find(table: List[Rule], method: String, segments: List[String])
      : Option[(Rule, List[(String, String)])] =
    table.iterator.flatMap(rule => matchOf(rule, method, segments).map(rule -> _)).nextOption()

  private def matchOf(rule: Rule, method: String, segs: List[String])
      : Option[List[(String, String)]] =
    if rule.method != method then None
    else if rule.segments.lastOption.contains("...") then
      val fixed = rule.segments.init
      Option.when(segs.size >= fixed.size && fixed.zip(segs).forall(_ == _))(Nil)
    else if rule.segments.size != segs.size then None
    else
      val pairs = rule.segments.zip(segs)
      Option.when(pairs.forall((p, s) => isVar(p) || p == s))(
        pairs.collect { case (p, s) if isVar(p) => p.drop(1).dropRight(1) -> s })

  private def isVar(s: String) = s.startsWith("{") && s.endsWith("}")

  /** What a request needs: an organization route, else a route of its project. */
  def decide(req: Request): Option[Decision] =
    val method = methodOf(req.method)
    val segs   = req.path.segments.toList
    find(org, method, segs) match
      case Some((rule, vars)) =>
        val project = vars.collectFirst { case ("project", p) => p }
          .filter(_ => rule.need.scope == Reach.Project)
        Some(Decision(rule.need, project, vars.map(_._2).mkString("/")))
      case None =>
        ProjectRoutes.target(req).toOption.flatMap { (name, inner) =>
          find(project, method, inner.path.segments.toList).map((rule, vars) =>
            Decision(rule.need, Some(name), vars.map(_._2).mkString("/")))
        }

  /** The routes that are not covered by a Signed entry (they must check signatures). */
  def unsigned(routes: Routes[?, ?]): List[String] =
    val signed = org.filter(_.need.scope == Reach.Signed)
    routes.routes.toList.map(_.routePattern.render).distinct.filterNot(covered(_, signed))

  /** The routes no table entry covers ("GET /x"). A route outside a project may be in either
    * table (decide falls back to the project table, for the built-in project); the catch-all
    * that sends calls to their project is checked through the project table instead, and
    * `projectRoutes` are matched against that table only. */
  def uncovered(routes: Routes[?, ?], projectRoutes: Boolean = false): List[String] =
    routes.routes.toList.map(_.routePattern.render).distinct
      .filterNot(covered(_, if projectRoutes then project else org ++ project))

  /** Does a table cover a rendered route pattern ("POST /jobs/{id}/retry")? */
  def covered(rendered: String, table: List[Rule]): Boolean =
    val (m, path) = rendered.span(_ != ' ')
    val segs      = split(path.trim)
    val dispatch  = segs.lastOption.exists(_.contains("..."))
    val methods   = if m == "*" || m == "ANY" then List("GET", "POST", "PUT", "DELETE") else List(m)
    dispatch || methods.exists(method => table.exists(rule => covers(rule, method, segs)))

  private def covers(rule: Rule, method: String, segs: List[String]): Boolean =
    rule.method == method && (
      if rule.segments.lastOption.contains("...") then
        segs.size >= rule.segments.size - 1 && rule.segments.init.zip(segs).forall(_ == _)
      else rule.segments.size == segs.size &&
        rule.segments.zip(segs).forall((p, s) => (isVar(p) && isVar(s)) || p == s))
