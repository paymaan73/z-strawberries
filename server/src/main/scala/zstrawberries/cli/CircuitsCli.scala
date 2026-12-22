// `z-strawberries circuits ...`: the circuit breakers of a project, one per host its jobs
// call (docs/circuit-breaker.md): list them, force one open or closed, reset it, and change
// the settings (from a JSON file, the same shape the API takes).
package zstrawberries.cli

import zio.*
import zio.json.*
import zstrawberries.model.*

object CircuitsCli:
  val usage: String =
    """|  circuits                                    every host's circuit: state, calls,
       |                                              failures, held jobs
       |  circuit HOST                                one host's circuit and its settings
       |  circuit open HOST                           force it open: jobs that call the host
       |                                              are held until it is closed or reset
       |  circuit close HOST                          force it closed: held jobs go on
       |  circuit reset HOST                          back to automatic, closed, fresh counts
       |  circuit settings FILE [--host HOST]         the project's default settings (or one
       |                                              host's) from a JSON file
       |  circuit settings --host HOST --remove       the host uses the defaults again"""
      .stripMargin

  def run(api: CliApi, words: List[String], o: Map[String, String], json: Boolean,
      flags: Set[String], read: String => IO[CliError, String]): IO[CliError, String] =
    def raw(text: IO[CliError, String])(pretty: String => IO[CliError, String]) =
      if json then text else text.flatMap(pretty)
    def one(text: IO[CliError, String]) = raw(text)(t => api.as[CircuitInfo](t).map(detail))
    words match
      case "circuits" :: Nil =>
        raw(api.get("/circuits"))(t => api.as[CircuitOverview](t).map(overview))
      case "circuit" :: "open" :: host :: Nil  => one(api.post(s"/circuits/${enc(host)}/open"))
      case "circuit" :: "close" :: host :: Nil => one(api.post(s"/circuits/${enc(host)}/close"))
      case "circuit" :: "reset" :: host :: Nil => one(api.post(s"/circuits/${enc(host)}/reset"))
      case "circuit" :: "settings" :: Nil if flags.contains("remove") || o.contains("remove") =>
        o.get("host") match
          case None => ZIO.fail(CliError("give the host with --host HOST", 2))
          case Some(h) => one(api.delete(s"/circuits/${enc(h)}/settings"))
      case "circuit" :: "settings" :: file :: Nil =>
        for
          text <- read(file)
          s    <- ZIO.fromEither(text.fromJson[CircuitSettings])
                    .mapError(e => CliError(s"$file is not circuit settings: $e", 2))
          out  <- o.get("host") match
                    case Some(h) => one(api.put(s"/circuits/${enc(h)}/settings", s.toJson))
                    case None =>
                      raw(api.put("/circuits/settings", s.toJson))(t =>
                        api.as[CircuitSettings](t).map(x =>
                          s"default circuit settings saved\n${settings(x)}"))
        yield out
      case "circuit" :: host :: Nil if !verbs(host) => one(api.get(s"/circuits/${enc(host)}"))
      case _ =>
        ZIO.fail(CliError(s"circuits: missing or extra arguments; usage:\n$usage", 2))

  private val verbs = Set("open", "close", "reset", "settings")

  def overview(o: CircuitOverview): String =
    if o.circuits.isEmpty then
      "No circuits yet: a host gets one when a job calls it (ctx.http with its URL), or when a " +
        "queue lists it in hosts."
    else
      Table.render(List("HOST", "STATE", "SINCE", "CALLS", "FAILED", "HELD", "TRIPS", "LAST ERROR"),
        o.circuits.map(c => List(c.host, state(c), Table.date(c.since), c.calls.toString,
          c.failures.toString, c.held.toString, c.trips.toString,
          c.lastError.getOrElse("").take(60)))) +
        (if o.held > 0 then s"\n${o.held} job(s) held" else "")

  def state(c: CircuitInfo): String =
    val base = c.state match
      case CircuitState.Closed   => "closed"
      case CircuitState.Open     => "OPEN"
      case CircuitState.HalfOpen => "half-open"
    c.forced.fold(base)(_ => s"$base (forced)")

  def detail(c: CircuitInfo): String =
    List(
      Some(s"${c.host}: ${state(c)} since ${Table.date(c.since)}"),
      c.retryAt.map(at => s"trial jobs go through at ${Table.date(at)}"),
      Some(s"window: ${c.failures} of ${c.calls} calls failed; ${c.consecutiveFailures} in a row"),
      Some(s"held jobs: ${c.held}; opened ${c.trips} time(s)"),
      c.lastError.map(e => s"last error: $e"),
      Some((if c.custom then "own settings: " else "settings (project defaults): ") +
        settings(c.settings))
    ).flatten.mkString("\n")

  def settings(s: CircuitSettings): String =
    if !s.enabled then "off (opens only by hand)"
    else
      val rate = Option.when(s.failureRatePercent > 0)(
        f"${s.failureRatePercent}%.0f%% of at least ${s.minCalls} calls in ${s.windowSeconds} s")
      val row = Option.when(s.consecutiveFailures > 0)(s"${s.consecutiveFailures} in a row")
      s"opens at ${(rate.toList ++ row).mkString(" or ")}; open ${s.openSeconds} s (up to " +
        s"${s.maxOpenSeconds} s); ${s.trialCalls} trial call(s); counts ${s.failOn.mkString(", ")}"

  private def enc(s: String) = java.net.URLEncoder.encode(s, "UTF-8").replace("+", "%20")
