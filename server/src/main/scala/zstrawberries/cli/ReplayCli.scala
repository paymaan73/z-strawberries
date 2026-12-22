// `z-strawberries replay ...`: replay an ended job in a sandbox and compare it with the
// original run, step by step (docs/replay.md); show kept replays, promote one to a real
// run, list the calls a job recorded.
package zstrawberries.cli

import zio.*
import zio.json.*
import zstrawberries.model.*
import zstrawberries.cli.Table.*

object ReplayCli:
  val usage: String =
    """|  replay ID [--payload FILE] [--handler H] [--allow-live] [--fresh]
       |                                              run an ended job again in a sandbox: its
       |                                              calls are answered from its recording,
       |                                              others are blocked (--allow-live runs
       |                                              them for real); shows the comparison
       |  replay show ID REPLAY                       a kept replay (kept for an hour)
       |  replay promote ID REPLAY                    run the job again for real with the
       |                                              payload of a replay that worked
       |  replays ID                                  the kept replays of a job
       |  calls ID                                    the calls the job recorded"""
      .stripMargin

  def run(api: CliApi, words: List[String], o: Map[String, String], json: Boolean,
      flags: Set[String], read: String => IO[CliError, String],
      resolve: String => IO[CliError, String]): IO[CliError, String] =
    def raw(text: IO[CliError, String])(pretty: String => IO[CliError, String]) =
      if json then text else text.flatMap(pretty)
    words match
      case "replay" :: "show" :: id :: replay :: Nil =>
        resolve(id).flatMap(full => raw(api.get(s"/jobs/$full/replays/${enc(replay)}"))(t =>
          api.as[Rehearsal](t).map(view)))
      case "replay" :: "promote" :: id :: replay :: Nil =>
        resolve(id).flatMap(full =>
          raw(api.post(s"/jobs/$full/replays/${enc(replay)}/promote"))(t =>
            api.as[Job](t).map(j => s"job ${j.id} runs again for real with the payload of " +
              s"replay ${short(replay)}\nfollow it with: z-strawberries watch ${short(j.id)}")))
      case "replay" :: id :: Nil =>
        for
          full    <- resolve(id)
          payload <- ZIO.foreach(o.get("payload"))(f => read(f).flatMap(payloadOf(f, _)))
          req      = RehearsalRequest(payload, o.get("handler"), flags.contains("allow-live"),
                       flags.contains("fresh"))
          out     <- raw(api.post(s"/jobs/$full/replays", req.toJson))(t =>
                       api.as[Rehearsal](t).map(view))
        yield out
      case "replays" :: id :: Nil =>
        resolve(id).flatMap(full => raw(api.get(s"/jobs/$full/replays"))(t =>
          api.as[List[RehearsalSummary]](t).map(list)))
      case "calls" :: id :: Nil =>
        resolve(id).flatMap(full => raw(api.get(s"/jobs/$full/calls"))(t =>
          api.as[List[RecordedCall]](t).map(calls)))
      case _ =>
        ZIO.fail(CliError(s"${words.headOption.getOrElse("replay")}: missing or extra " +
          s"arguments; usage:\n$usage", 2))

  /** A payload file: a JSON object (see RehearsalRequest.payloadFrom). */
  def payloadOf(file: String, text: String): IO[CliError, Map[String, String]] =
    ZIO.fromEither(RehearsalRequest.payloadFrom(text)).mapError(e => CliError(s"$file: $e", 2))

  def view(r: Rehearsal): String =
    val o      = r.original
    val result = (r.status: RehearsalStatus) match
      case RehearsalStatus.Succeeded => "Succeeded"
      case other => s"$other (${r.errorCode.fold("")(c => s"$c: ")}${r.error.getOrElse("")})"
    val orig   =
      s"${o.status}" + o.error.fold("")(e => s" (${o.errorCode.fold("")(c => s"$c: ")}$e)")
    val head = List(
      "replay"   -> s"${r.id} of job ${r.jobId}",
      "handler"  -> (r.handler + (if r.handlerChanged then " (another handler)" else "")),
      "payload"  -> (if r.editedKeys.isEmpty then "the job's own"
                     else s"edited: ${r.editedKeys.mkString(", ")}"),
      "mode"     -> List(Some("sandbox"), Option.when(r.allowLive)("live calls allowed"),
                      Option.when(r.fresh)("fresh (saved steps ignored)")).flatten.mkString(", "),
      "result"   -> s"$result in ${r.durationMs} ms",
      "original" -> (s"$orig after ${o.attempts} attempt(s)" + o.lastAttempt.fold(
                      ", no recorded calls")(a => s"; follows attempt $a (${o.calls} calls)")),
      "by"       -> s"${r.by} at ${date(r.startedAt)}"
    ).map((k, v) => s"${k.padTo(9, ' ')} $v").mkString("\n")
    val steps = render(List("#", "CALL", "ANSWERED BY", "RESULT", "TOOK", "WAS"),
      r.steps.map(s => List(s.n.toString, s"${s.kind} ${s.method} ${clip(s.target)}",
        answer(s), if s.ok then "ok" else s"failed: ${clip(s.error.getOrElse(""))}",
        s"${s.durationMs} ms", s.recorded.fold("-")(c => s"${c.durationMs} ms"))))
    val diffs = r.steps.filter(s => s.recorded.isEmpty && s.nearest.isDefined).map { s =>
      val n = s.nearest.get
      s"  #${s.n} sent     ${clip(s.body)}\n     recorded ${clip(n.body)} (recorded #${n.n})"
    }
    val missing = render(List("#", "CALL", "ATTEMPT"),
      r.missing.map(c => List(c.n.toString, s"${c.kind} ${c.method} ${clip(c.target)}",
        c.attempt.toString)))
    val promote = Option.when(r.status == RehearsalStatus.Succeeded && r.edited &&
      r.promotedAt.isEmpty)(s"Run it for real with this payload:\n  z-strawberries replay " +
      s"promote ${short(r.jobId)} ${r.id}")
    (List(head, s"Calls\n$steps") ++
      Option.when(diffs.nonEmpty)(s"Sent instead of the recorded call\n${diffs.mkString("\n")}") ++
      Option.when(r.missing.nonEmpty)(s"Recorded but not made by the replay\n$missing") ++
      promote).mkString("\n\n")

  private def answer(s: RehearsalStep): String =
    val by = s.recorded.fold("")(c => s" #${c.n}")
    s.outcome match
      case CallMatch.InOrder        => s"recorded$by"
      case CallMatch.OutOfOrder     => s"recorded$by (out of order)"
      case CallMatch.EarlierAttempt => s"recorded$by (attempt ${s.recorded.fold(0)(_.attempt)})"
      case CallMatch.Blocked        => "BLOCKED"
      case CallMatch.Live           => "LIVE"

  def list(all: List[RehearsalSummary]): String =
    render(List("REPLAY", "STARTED", "HANDLER", "RESULT", "CALLS", "BLOCKED", "EDITED", "BY"),
      all.map(r => List(r.id, date(r.startedAt), r.handler, r.status.toString, r.steps.toString,
        r.blocked.toString, if r.edited then "yes" else "no", r.by)))

  def calls(all: List[RecordedCall]): String =
    render(List("#", "ATTEMPT", "CALL", "OK", "TOOK", "ANSWER"),
      all.map(c => List(c.n.toString, c.attempt.toString + (if c.undo then " undo" else ""),
        s"${c.kind} ${c.method} ${clip(c.target)}", if c.ok then "yes" else "no",
        s"${c.durationMs} ms", clip(c.response.orElse(c.error).getOrElse("")))))

  private def clip(text: String): String =
    val one = text.replace('\n', ' ')
    if one.length <= 60 then one else one.take(57) + "..."

  private def enc(text: String): String =
    java.net.URLEncoder.encode(text, "UTF-8").replace("+", "%20")
