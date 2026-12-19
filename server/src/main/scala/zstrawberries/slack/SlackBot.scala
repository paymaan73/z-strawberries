// What the Slack app does: slash commands (/zs status, busy, alerts, retry, pause, resume,
// ack), questions in plain language (answered by the built-in assistant with the same tools
// and business context as the dashboard's Ask page), and buttons (Confirm, Acknowledge,
// Retry failed, Pause queue). Every change goes through the project's own API, in-process,
// so the rules are the API's and a cluster forwards it to the project's leader. Changes
// need ZSTRAWBERRIES_AI_WRITE=on and a click on Confirm.
package zstrawberries.slack

import zio.*
import zio.http.{Client, Method}
import zio.json.*
import zio.json.ast.Json
import zstrawberries.ai.{AiParts, AiRoutes, ToolSpecs}
import zstrawberries.alerts.{Messages, Rules}
import zstrawberries.model.*

/** An answer in Slack: text (mrkdwn), optional blocks, seen by the channel or only the user. */
final case class SlackReply(text: String, blocks: List[Json.Obj] = Nil, inChannel: Boolean = false):
  def json: Json.Obj =
    Json.Obj((List(
      "response_type" -> Json.Str(if inChannel then "in_channel" else "ephemeral"),
      "text" -> Json.Str(SlackText.cut(text))) ++
      Option.when(blocks.nonEmpty)("blocks" -> Json.Arr(blocks*))).toSeq*)

final class SlackBot(config: SlackConfig, ai: AiParts, api: SlackApi,
    audit: SlackAudit = SlackAudit.none):
  import SlackBot.*

  val usage: String =
    """*z-strawberries in Slack*
      |`/zs status [project]`  queues, waiting and running jobs, open incidents
      |`/zs busy [project]`  what runs right now
      |`/zs alerts [project]`  open incidents
      |`/zs retry <job id> [project]`  run an ended job again (asks to confirm)
      |`/zs pause <queue> [project]`, `/zs resume <queue> [project]`  (ask to confirm)
      |`/zs ack <incident id> [project]`  acknowledge an incident
      |`/zs <question>`  ask in plain language, like `/zs what failed in payments in the last hour?`
      |Changes need ZSTRAWBERRIES_AI_WRITE=on on the server.""".stripMargin

  /** A slash command's text: the quick answer, and slower work whose answer goes to the
    * response_url (a question for the assistant). */
  def command(text: String, user: String, channel: Option[String], responseUrl: Option[String])
      : URIO[Client, (SlackReply, Option[URIO[Client, Unit]])] =
    val words = text.trim.split("\\s+").toList.filter(_.nonEmpty)
    known(words, user, channel) match
      case Some(run) => run.map(_ -> None)
      case None =>
        val question = text.trim
        val project = config.projectFor(channel)
        val later = responseUrl.map(url =>
          answer(question, project, user).flatMap(r => api.respond(url, r.json)))
        ZIO.succeed(SlackReply(s"Looking into it: _${Messages.escape(question.take(200))}_",
          inChannel = true) -> later)

  /** A mention of the app or a direct message: a command or a question, answered in a
    * thread. */
  def mention(text: String, user: String, channel: String, thread: Option[String])
      : URIO[Client, Unit] =
    val clean = text.replaceAll("<@[A-Z0-9]+>", "").trim
    val words = clean.split("\\s+").toList.filter(_.nonEmpty)
    val reply = known(words, user, Some(channel))
      .getOrElse(answer(clean, config.projectFor(Some(channel)), user))
    reply.flatMap(r => api.postMessage(channel, thread, Json.Obj(
      (List("text" -> Json.Str(SlackText.cut(r.text))) ++
        Option.when(r.blocks.nonEmpty)("blocks" -> Json.Arr(r.blocks*))).toSeq*)))

  // A command when the words are one of ours with the right number of words.
  private def known(words: List[String], user: String, channel: Option[String])
      : Option[URIO[Client, SlackReply]] =
    def in(rest: List[String]) = rest.headOption.getOrElse(config.projectFor(channel))
    words.map(_.toLowerCase).headOption.flatMap {
      case "help" if words.size == 1 => Some(ZIO.succeed(SlackReply(usage)))
      case "status" if words.size <= 2 => Some(status(in(words.tail)))
      case "busy" if words.size <= 2 => Some(busy(in(words.tail)))
      case "alerts" if words.size <= 2 => Some(alerts(in(words.tail)))
      case "retry" if words.size == 2 || words.size == 3 =>
        Some(propose(user, "retry_job", Map("job_id" -> words(1)), in(words.drop(2))))
      case ("pause" | "resume") if words.size == 2 || words.size == 3 =>
        Some(propose(user, s"${words.head.toLowerCase}_queue", Map("queue" -> words(1)),
          in(words.drop(2))))
      case "ack" if words.size == 2 || words.size == 3 =>
        Some(ack(in(words.drop(2)), words(1), user).map(SlackReply(_, inChannel = true)))
      case _ => None
    }

  // ---- read commands ----

  private def status(project: String): URIO[Client, SlackReply] =
    (for
      queues <- ai.system.get[List[QueueInfo]](project, "/queues")
      open   <- ai.system.get[List[Incident]](project, "/alerts/incidents?open=true")
                  .orElseSucceed(Nil)
      org    <- ai.system.org
    yield
      val leader = org.projects.find(_.name == project).flatMap(_.leader)
        .fold("")(l => s" (leader $l)")
      val rows = queues.map { q =>
        val failed = q.counts.getOrElse("Failed", 0)
        val parts = List(s"${q.waiting} waiting", s"${q.running} running") ++
          Option.when(failed > 0)(s"$failed failed") ++ Option.when(q.paused)("*paused*") ++
          q.saturation.flatMap(_.hint).map(h => s"_${Messages.escape(h)}_")
        s"- `${q.config.name}`: ${parts.mkString(", ")}"
      }
      val incidents =
        if open.isEmpty then "No open incidents."
        else s"*${open.size} open incident(s)*: " +
          open.take(3).map(i => Messages.escape(i.title)).mkString("; ") + " (`/zs alerts`)"
      SlackReply((s"*Project $project*$leader" :: rows ++ List(incidents)).mkString("\n"),
        inChannel = true)).catchAll(e => ZIO.succeed(SlackReply(s"Could not read $project: $e")))

  private def busy(project: String): URIO[Client, SlackReply] =
    ai.system.node(Method.GET, s"/busy?project=${enc(project)}").flatMap(r =>
      ai.system.decode[BusyReport](r)).map { b =>
      val rows = b.jobs.take(10).map(j =>
        s"- <${SlackText.jobLink(config.publicUrl, j.project, j.id)}|${j.id.take(8)}> " +
          s"${j.handler} in ${j.queue} on ${j.node}, ${Rules.duration(j.runningMillis / 1000)}, " +
          s"attempt ${j.attempt}/${j.maxAttempts}" +
          (if j.stuck then s", *stuck* (nothing for ${Rules.duration(j.idleSeconds)})" else "") +
          j.activity.fold("")(a => s": ${Messages.escape(a.take(120))}"))
      val stuck = b.jobs.count(_.stuck)
      val head = if b.jobs.isEmpty then s"Nothing runs in $project right now."
                 else s"*${b.jobs.size} job(s) running in $project*" +
                   (if stuck > 0 then s", $stuck stuck" else "")
      val more = Option.when(b.jobs.size > 10)(s"... and ${b.jobs.size - 10} more").toList
      val partial = Option.when(b.partial)("_Some nodes did not answer; their jobs are missing._")
      SlackReply((head :: rows ++ more ++ partial.toList).mkString("\n"), inChannel = true)
    }.catchAll(e => ZIO.succeed(SlackReply(s"Could not read what runs: $e")))

  private def alerts(project: String): URIO[Client, SlackReply] =
    ai.system.get[List[Incident]](project, "/alerts/incidents?open=true").map { open =>
      if open.isEmpty then SlackReply(s"No open incidents in $project.", inChannel = true)
      else SlackReply((s"*${open.size} open incident(s) in $project*" :: open.take(15).map(i =>
        s"- `${i.id.take(8)}` [${i.severity}] ${Messages.escape(i.title)}, since " +
          s"${Messages.stamp(i.openedAt)}" + i.ackedBy.fold("")(b => s", acknowledged by $b")))
        .mkString("\n"), inChannel = true)
    }.catchAll(e => ZIO.succeed(SlackReply(s"Could not read the incidents: $e")))

  private def ack(project: String, id: String, user: String): URIO[Client, String] =
    if !config.mayWrite(user) then
      audit.record(user, "alerts.ack", id, project, "denied", notAllowed).as(notAllowed)
    else (for
      full <- if id.length >= 36 then ZIO.succeed(id)
              else ai.system.get[List[Incident]](project, "/alerts/incidents?open=true")
                .map(_.filter(_.id.startsWith(id))).flatMap {
                  case List(one) => ZIO.succeed(one.id)
                  case Nil       => ZIO.fail(s"no open incident starts with $id")
                  case many      => ZIO.fail(s"$id matches ${many.size} incidents; type more")
                }
      reply <- ai.system.project(project, Method.POST, s"/alerts/incidents/$full/ack",
                 Some(AckRequest(Some(s"<@$user> in Slack")).toJson))
      i     <- ai.system.decode[Incident](reply)
      _     <- audit.record(user, "alerts.ack", full, project, "ok", i.title)
    yield s"Acknowledged by <@$user>: ${Messages.escape(i.title)}")
      .catchAll(e => audit.record(user, "alerts.ack", id, project, "error", e)
        .as(s"Could not acknowledge: $e"))

  // ---- changes: offered with Confirm and Cancel ----

  private def propose(user: String, tool: String, args: Map[String, String], project: String)
      : URIO[Client, SlackReply] =
    val input = Json.Obj(args.map((k, v) => k -> (Json.Str(v): Json)).toSeq*)
    writeProblem(user) match
      case Some(problem) => ZIO.succeed(SlackReply(problem))
      case None =>
        val summary = ai.tools.describe(tool, input, project)
        ZIO.succeed(confirmReply(s"$summary?", tool, input.toJson, project))

  private def confirmReply(text: String, tool: String, input: String, project: String)
      : SlackReply =
    val value = Json.Obj("tool" -> Json.Str(tool), "input" -> Json.Str(input),
      "project" -> Json.Str(project)).toJson
    SlackReply(text, List(
      Json.Obj("type" -> Json.Str("section"), "text" -> Messages.mrkdwn(Messages.escape(text))),
      Json.Obj("type" -> Json.Str("actions"), "elements" -> Json.Arr(
        button("Confirm", "zs_confirm", value, Some("primary")),
        button("Cancel", "zs_cancel", "cancel", None)))))

  /** Why this user may not make changes from Slack now, if not. */
  def writeProblem(user: String): Option[String] =
    if !ai.tools.write then
      Some("Changes from Slack are off. Set ZSTRAWBERRIES_AI_WRITE=on on the server to allow " +
        "them (each one still needs a Confirm).")
    else if !config.mayWrite(user) then Some(notAllowed)
    else None

  private def notAllowed: String =
    if config.writeUsers.isEmpty then "Access control is on: changes from Slack need the " +
      "Slack user ids that may make them in ZSTRAWBERRIES_SLACK_WRITE_USERS."
    else "You may not make changes from Slack (ZSTRAWBERRIES_SLACK_WRITE_USERS)."

  // The audit record of a change from Slack: denied, or ok/error from its outcome.
  private def audited(user: String, action: String, target: String, project: String)(
      run: ZIO[Client, String, String]): URIO[Client, String] =
    run.foldZIO(
      e =>
        val why = e.stripPrefix(deniedMark)
        audit.record(user, action, target, project,
          if e.startsWith(deniedMark) then "denied" else "error", why).as(s"Not done: $why"),
      t => audit.record(user, action, target, project,
        if t.startsWith("Not done") then "error" else "ok", t.take(300)).as(t))

  private val deniedMark = "denied: "

  // ---- questions ----

  def answer(question: String, project: String, user: String): URIO[Client, SlackReply] =
    ai.assistant match
      case None =>
        ZIO.succeed(SlackReply(s"I can not answer questions yet: ${AiRoutes.setupHelp} " +
          "Meanwhile these work:\n" + usage))
      case Some(assistant) if question.isEmpty => ZIO.succeed(SlackReply(usage))
      case Some(assistant) =>
        val request = ChatRequest(List(ChatMessage("user", question)), Some(project))
        assistant.chat(request, project).map { r =>
          val text = SlackText.fromMarkdown(r.answer, config.publicUrl, project)
          r.pending.filter(_ => writeProblem(user).isEmpty) match
            case Some(p) =>
              val c = confirmReply(s"${p.summary}?", p.tool, p.input, p.project)
              SlackReply(text, Json.Obj("type" -> Json.Str("section"),
                "text" -> Messages.mrkdwn(SlackText.cut(text, 2900))) :: c.blocks, inChannel = true)
            case None =>
              val extra = r.pending.flatMap(_ => writeProblem(user)).fold("")(p => s"\n\n_${p}_")
              SlackReply(text + extra, inChannel = true)
        }.catchAll(e => ZIO.succeed(SlackReply(s"The assistant could not answer: ${e.message}")))

  // ---- buttons ----

  /** A click on one of our buttons. The answer goes to the payload's response_url. */
  def click(payload: Json.Obj): URIO[Client, Unit] =
    val user = field(payload, "user", "id").getOrElse("")
    val url = string(payload, "response_url")
    val action = payload.get("actions").collect { case Json.Arr(a) => a.headOption }.flatten
      .collect { case o: Json.Obj => o }
    val id = action.flatMap(string(_, "action_id")).getOrElse("")
    val value = action.flatMap(string(_, "value")).getOrElse("")
    def say(text: String, replace: Boolean = false, inChannel: Boolean = false) =
      ZIO.foreachDiscard(url)(u => api.respond(u, Json.Obj(
        "text" -> Json.Str(SlackText.cut(text)),
        "replace_original" -> Json.Bool(replace),
        "response_type" -> Json.Str(if inChannel then "in_channel" else "ephemeral"))))
    val ref = value.fromJson[Json.Obj].toOption
    def refOf(key: String) = ref.flatMap(string(_, key))
    id match
      case "zs_cancel" => say("Cancelled.", replace = true)
      case "zs_confirm" =>
        val tool    = ref.flatMap(string(_, "tool")).getOrElse("")
        val project = ref.flatMap(string(_, "project")).getOrElse(config.project)
        audited(user, tool, ref.flatMap(string(_, "input")).getOrElse(""), project)(for
          v       <- ZIO.fromOption(ref).orElseFail("the button lost its action")
          _       <- ZIO.fromOption(string(v, "tool")).orElseFail("no tool")
          input   <- ZIO.fromOption(string(v, "input").flatMap(_.fromJson[Json.Obj].toOption))
                       .orElseFail("no input")
          _       <- ZIO.foreachDiscard(writeProblem(user))(p => ZIO.fail(deniedMark + p))
          _       <- ZIO.when(!ToolSpecs.write.exists(_.name == tool))(
                       ZIO.fail(s"$tool is no change"))
          _       <- ZIO.logInfo(
                       s"slack: <$user> confirmed ${ai.tools.describe(tool, input, project)}")
          out     <- ai.tools.call(tool, input, project)
        yield done(out, user))
          .flatMap(t => say(t, replace = true, inChannel = true))
      case "zs_ack" =>
        (refOf("p"), refOf("i")) match
          case (Some(p), Some(i)) => ack(p, i, user).flatMap(say(_, inChannel = true))
          case _                  => say("The button lost its incident.")
      case "zs_retry_failed" | "zs_pause_queue" =>
        (refOf("p"), refOf("i")) match
          case (Some(p), Some(i)) =>
            writeProblem(user) match
              case Some(problem) =>
                audit.record(user, id.stripPrefix("zs_"), i, p, "denied", problem) *> say(problem)
              case None => incidentAction(id, p, i, user).flatMap(say(_, inChannel = true))
          case _ => say("The button lost its incident.")
      case _ => ZIO.unit // "Open in dashboard" and others: Slack opens the link itself

  private def done(out: zstrawberries.ai.ToolOutcome, user: String): String =
    if out.isError then s"Not done: ${out.summary}" else s"Done by <@$user>: ${out.summary}"

  // The alert buttons: the incident says which queue, handler and error code.
  private def incidentAction(id: String, project: String, incident: String, user: String)
      : URIO[Client, String] =
    ai.system.get[Incident](project, s"/alerts/incidents/$incident").flatMap { i =>
      val l = i.labels
      val (tool, args) =
        if id == "zs_pause_queue" then "pause_queue" -> l.get("queue").map("queue" -> _).toList
        else "retry_failed_jobs" -> (l.get("queue").map("queue" -> _).toList ++
          l.get("handler").filter(_ => i.group.contains("handler=")).map("handler" -> _) ++
          l.get("errorCode").filter(_ => i.group.contains("errorCode=")).map("error_code" -> _))
      val input = Json.Obj(args.map((k, v) => k -> (Json.Str(v): Json))*)
      // Never a retry of every failed job of the project: the incident must name a queue.
      if !l.contains("queue") then ZIO.succeed("This incident names no queue.")
      else
        audited(user, tool, s"incident $incident: ${input.toJson}", project)(
          ZIO.logInfo(s"slack: <$user> confirmed ${ai.tools.describe(tool, input, project)}") *>
            ai.tools.call(tool, input, project).map(out => done(out, user)))
    }.catchAll(e => ZIO.succeed(s"Not done: $e"))

object SlackBot:
  def button(text: String, id: String, value: String, style: Option[String]): Json.Obj =
    Json.Obj((List("type" -> Json.Str("button"), "action_id" -> Json.Str(id),
      "text" -> Messages.plain(text), "value" -> Json.Str(value)) ++
      style.map("style" -> Json.Str(_))).toSeq*)

  def string(o: Json.Obj, key: String): Option[String] =
    o.get(key).collect { case Json.Str(s) => s }

  def field(o: Json.Obj, outer: String, inner: String): Option[String] =
    o.get(outer).collect { case x: Json.Obj => x }.flatMap(string(_, inner))

  private def enc(s: String) = java.net.URLEncoder.encode(s, "UTF-8").replace("+", "%20")
