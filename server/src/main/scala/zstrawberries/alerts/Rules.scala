// What the alert rules see in a project at one moment, and which groups fire. Pure: the
// runner (ProjectAlerts) gathers a Snapshot, this file turns rules into Signals.
package zstrawberries.alerts

import zstrawberries.model.*

/** One failed attempt (`last`: the job gave up, status Failed). */
final case class Failure(
    jobId: String,
    queue: String,
    handler: String,
    code: String,
    message: String,
    at: Long,
    last: Boolean)

/** A project at one moment, as far as the rules need it. */
final case class Snapshot(
    project: String,
    now: Long,
    failures: List[Failure] = Nil,   // new since the last evaluation
    ended: List[Job] = Nil,          // jobs that ended (Succeeded or Failed), any age
    queues: List[QueueInfo] = Nil,
    running: List[BusyJob] = Nil,
    cluster: Option[ClusterOverview] = None,
    // cluster rules: since when each node or project has been without (from the runner)
    downSince: Map[String, Long] = Map.empty,
    circuits: List[CircuitInfo] = Nil,
    // SchemaDrift: the newest drift checks of every handler, oldest first
    drift: Map[String, Vector[zstrawberries.schemas.DriftCheck]] = Map.empty,
    // NewError: groups seen for the first time or regressed lately (the time it happened)
    newErrors: List[(ErrorGroup, Long)] = Nil,
    // ErrorSpike: open groups with the times of their newest failures
    errorGroups: List[(ErrorGroup, Vector[Long])] = Nil
)

/** A group of a rule that fires now. `count` and `jobs` add up for JobFailed. */
final case class Signal(
    group: String,
    labels: Map[String, String],
    title: String,
    detail: String,
    count: Int = 1,
    jobs: List[String] = Nil)

object Rules:
  val labelNames =
    List("project", "queue", "handler", "errorCode", "job", "node", "host", "field", "error")

  def defaultGroupBy(kind: AlertKind): List[String] = kind match
    case AlertKind.JobFailed         => List("queue", "errorCode")
    case AlertKind.FailureRate       => List("queue")
    case AlertKind.QueueBacklog      => List("queue")
    case AlertKind.JobStuck          => List("job")
    case AlertKind.QueuePaused       => List("queue")
    case AlertKind.NodeNotReady      => List("node")
    case AlertKind.ProjectLeaderless => List("project")
    case AlertKind.CircuitOpen       => List("host")
    case AlertKind.SchemaDrift       => List("handler", "field")
    case AlertKind.NewError          => List("error")
    case AlertKind.ErrorSpike        => List("error")

  /** The time limit of a duration rule, with the kind's default. */
  def limitSeconds(r: AlertRule): Long = r.seconds.getOrElse(r.kind match
    case AlertKind.JobStuck     => 1800L
    case AlertKind.QueuePaused  => 3600L
    case AlertKind.QueueBacklog => 900L
    case AlertKind.CircuitOpen  => 0L
    case _                      => 60L)

  /** Event rules count occurrences; the others fire while a condition holds. */
  def counts(kind: AlertKind): Boolean = kind == AlertKind.JobFailed || kind == AlertKind.NewError

  /** Rules about the whole cluster, evaluated by the leader of the default project. */
  def clusterWide(kind: AlertKind): Boolean =
    kind == AlertKind.NodeNotReady || kind == AlertKind.ProjectLeaderless

  def evaluate(r: AlertRule, s: Snapshot): List[Signal] =
    val signals = r.kind match
      case AlertKind.JobFailed         => jobFailed(r, s)
      case AlertKind.FailureRate       => failureRate(r, s)
      case AlertKind.QueueBacklog      => backlog(r, s)
      case AlertKind.JobStuck          => stuck(r, s)
      case AlertKind.QueuePaused       => paused(r, s)
      case AlertKind.NodeNotReady      => nodes(r, s)
      case AlertKind.ProjectLeaderless => leaderless(r, s)
      case AlertKind.CircuitOpen       => circuitOpen(r, s)
      case AlertKind.SchemaDrift       => schemaDrift(r, s)
      case AlertKind.NewError          => newError(r, s)
      case AlertKind.ErrorSpike        => errorSpike(r, s)
    // One signal per group: several candidates of one group (two stuck jobs grouped by
    // queue) become one, with the counts added.
    signals.groupBy(_.group).values.map { same =>
      val first = same.head
      if same.size == 1 then first
      else first.copy(count = same.map(_.count).sum, jobs = same.flatMap(_.jobs).distinct.take(5),
        detail = s"${same.size} of them; first: ${first.detail}")
    }.toList.sortBy(_.group)

  private def wanted(r: AlertRule, queue: String, handler: String): Boolean =
    (r.queues.isEmpty || r.queues.contains(queue)) &&
      (r.handlers.isEmpty || r.handlers.contains(handler))

  /** The group key and labels of a signal: the rule's labels that make one incident. */
  def group(r: AlertRule, all: Map[String, String]): (String, Map[String, String]) =
    val by = if r.groupBy.isEmpty then defaultGroupBy(r.kind) else r.groupBy
    val kept = all.filter((k, _) => by.contains(k) || k == "project")
    val key = by.map(l => s"$l=${all.getOrElse(l, "")}").mkString(",")
    (if key.isEmpty then "all" else key, kept)

  // Titles and details carry error texts: no secret from a URL goes out (Redact).
  private def signal(r: AlertRule, labels: Map[String, String], title: String, detail: String,
      count: Int = 1, jobs: List[String] = Nil): Signal =
    val (key, kept) = group(r, labels)
    Signal(key, kept, zstrawberries.engine.Redact.text(title),
      zstrawberries.engine.Redact.text(detail), count, jobs)

  private def jobFailed(r: AlertRule, s: Snapshot): List[Signal] =
    val hits = s.failures.filter(f =>
      wanted(r, f.queue, f.handler) && (r.errorCodes.isEmpty || r.errorCodes.contains(f.code)) &&
        (!r.lastAttemptOnly || f.last))
    hits.groupBy(f => group(r, labelsOf(s.project, f))._1).values.toList.map { same =>
      val newest = same.maxBy(_.at)
      val n = same.size
      val gave = if r.lastAttemptOnly then "gave up" else "failed"
      // No number in the title: the incident keeps counting (its count is a fact).
      val title =
        if same.map(_.jobId).distinct.size == 1 then
          s"Job ${short(newest.jobId)} $gave in ${newest.queue}: ${newest.code}"
        else s"Jobs $gave in ${newest.queue}: ${same.map(_.code).distinct.take(3).mkString(", ")}"
      val detail = s"${newest.handler} ${if newest.last then "gave up" else "attempt failed"} " +
        s"with ${newest.code}: ${newest.message.take(300)}"
      signal(r, labelsOf(s.project, newest), title, detail, n,
        same.sortBy(-_.at).map(_.jobId).distinct.take(5))
    }

  private def labelsOf(project: String, f: Failure): Map[String, String] =
    Map("project" -> project, "queue" -> f.queue, "handler" -> f.handler, "errorCode" -> f.code,
      "job" -> f.jobId)

  private def failureRate(r: AlertRule, s: Snapshot): List[Signal] =
    val since = s.now - r.windowMinutes.toLong * 60000L
    val recent = s.ended.filter(j => j.updatedAt >= since && wanted(r, j.queue, j.handler) &&
      (j.status == JobStatus.Succeeded || j.status == JobStatus.Failed))
    val by = if r.groupBy.isEmpty then defaultGroupBy(r.kind) else r.groupBy
    val groups = recent.groupBy(j => if by.contains("queue") then j.queue else "")
    groups.toList.flatMap { (queue, jobs) =>
      val failed = jobs.count(_.status == JobStatus.Failed)
      val share = if jobs.isEmpty then 0.0 else failed * 100.0 / jobs.size
      Option.when(jobs.size >= r.minJobs && failed > 0 && share >= r.percent) {
        val where = if queue.isEmpty then s"project ${s.project}" else queue
        val labels = Map("project" -> s.project) ++ Option.when(queue.nonEmpty)("queue" -> queue)
        signal(r, labels, f"Failure rate ${share}%.0f%% in $where",
          s"$failed of ${jobs.size} jobs that ended in the last ${r.windowMinutes} min failed " +
            f"(limit ${r.percent}%.0f%%)",
          jobs = jobs.filter(_.status == JobStatus.Failed).sortBy(-_.updatedAt).map(_.id).take(5))
      }
    }

  private def backlog(r: AlertRule, s: Snapshot): List[Signal] =
    s.queues.filter(q => r.queues.isEmpty || r.queues.contains(q.config.name)).flatMap { q =>
      val name = q.config.name
      val labels = Map("project" -> s.project, "queue" -> name)
      q.saturation.flatMap { sat =>
        val old = r.seconds.exists(limit => sat.oldestWaitSeconds >= limit)
        val hint = sat.hint.filter(_ => r.saturated)
        if old then
          Some(signal(r, labels,
            s"Queue $name: the oldest job waits ${duration(sat.oldestWaitSeconds)}",
            s"${sat.waiting} waiting, ${sat.busy} of ${sat.workers} lanes busy" +
              hint.fold("")(h => s". $h")))
        else hint.map(h => signal(r, labels, s"Queue $name is saturated", h))
      }
    }

  private def stuck(r: AlertRule, s: Snapshot): List[Signal] =
    val limit = limitSeconds(r) * 1000L
    s.running.filter(j => wanted(r, j.queue, j.handler)).flatMap { j =>
      val long = j.runningMillis >= limit
      // Quiet time: since its newest timeline line, or since its newest heartbeat when the
      // row has one (idleSeconds also counts ctx.heartbeat and script output lines).
      val byLine = j.activityAt.fold(Long.MaxValue)(at => s.now - at)
      val quiet  =
        if j.idleSeconds > 0 || j.stuck then byLine.min(j.idleSeconds * 1000L) else byLine
      val idle   = r.idleSeconds.exists(i => quiet >= i * 1000L)
      // The engine's own stuck mark (the queue's or job's stuckAfterSeconds) fires the rule too.
      Option.when(long || idle || j.stuck) {
        val labels = Map("project" -> s.project, "queue" -> j.queue, "handler" -> j.handler,
          "job" -> j.id)
        val title =
          if long then s"Job ${short(j.id)} (${j.handler} in ${j.queue}) runs for " +
            duration(j.runningMillis / 1000)
          else if j.stuck && !idle then s"Job ${short(j.id)} (${j.handler} in ${j.queue}) is " +
            s"stuck: nothing for ${duration(j.idleSeconds)}"
          else s"Job ${short(j.id)} (${j.handler} in ${j.queue}) says nothing for " +
            duration((if quiet == Long.MaxValue then s.now - j.startedAt else quiet) / 1000)
        signal(r, labels, title, s"On ${j.node}, attempt ${j.attempt} of ${j.maxAttempts}; " +
          s"newest line: ${j.activity.getOrElse("(none)")}", jobs = List(j.id))
      }
    }

  private def paused(r: AlertRule, s: Snapshot): List[Signal] =
    val limit = limitSeconds(r) * 1000L
    s.queues.filter(q => q.paused && (r.queues.isEmpty || r.queues.contains(q.config.name)))
      .flatMap { q =>
        val since = q.pausedSince.getOrElse(s.now)
        Option.when(s.now - since >= limit)(signal(r,
          Map("project" -> s.project, "queue" -> q.config.name),
          s"Queue ${q.config.name} has been paused for ${duration((s.now - since) / 1000)}",
          s"${q.waiting} job(s) wait; resume it with: " +
            s"z-strawberries queue resume ${q.config.name}"))
      }

  private def nodes(r: AlertRule, s: Snapshot): List[Signal] =
    val limit = limitSeconds(r) * 1000L
    s.cluster.toList.flatMap(_.nodes).flatMap { n =>
      val since = s.downSince.get(s"node:${n.node}")
      Option.when(since.exists(s.now - _ >= limit)) {
        val why = if !n.reachable then s"not reachable (${n.message.getOrElse("no answer")})"
                  else s"not ready (${n.readiness})"
        signal(r, Map("project" -> s.project, "node" -> n.node), s"Node ${n.node} is $why",
          s"For ${duration((s.now - since.get) / 1000)}. Its projects moved to other nodes " +
            "if it does not come back.")
      }
    }

  private def leaderless(r: AlertRule, s: Snapshot): List[Signal] =
    val limit = limitSeconds(r) * 1000L
    s.cluster.toList.flatMap(_.projects).flatMap { p =>
      val since = s.downSince.get(s"project:${p.project}")
      Option.when(since.exists(s.now - _ >= limit) && p.leader.isEmpty)(
        signal(r, Map("project" -> p.project), s"Project ${p.project} has no leader",
          s"For ${duration((s.now - since.get) / 1000)}: none of its jobs runs. Check the " +
            "cluster page and the nodes' logs."))
    }

  // Open and half-open count: the incident is resolved once the circuit is closed again.
  private def circuitOpen(r: AlertRule, s: Snapshot): List[Signal] =
    val limit = limitSeconds(r) * 1000L
    s.circuits.filter(c => c.state != CircuitState.Closed &&
        (r.hosts.isEmpty || r.hosts.contains(c.host))).flatMap { c =>
      val since = c.openSince.getOrElse(c.since)
      Option.when(s.now - since >= limit) {
        val how = c.forced.fold(c.lastError.fold("")(e => s"; last error: ${e.take(200)}"))(_ =>
          "; forced open by hand")
        val next = c.retryAt.fold("")(at => s"; trial jobs go through in " +
          duration(((at - s.now) / 1000).max(0)))
        val state = if c.state == CircuitState.HalfOpen then " (half-open: trial jobs run)" else ""
        signal(r, Map("project" -> s.project, "host" -> c.host), s"Circuit open for ${c.host}",
          s"Open for ${duration((s.now - since) / 1000)}$state; ${c.failures} of ${c.calls} " +
            s"calls failed in the last ${c.settings.windowSeconds} s$how. " +
            s"${c.held} job(s) held$next.")
      }
    }

  // A field missing, of another type or null in at least `percent` of the handler's newest
  // `lastJobs` checked payloads (and at least `minJobs` of them). Unexpected fields never
  // fire: they are information only.
  private def schemaDrift(r: AlertRule, s: Snapshot): List[Signal] =
    s.drift.toList.sortBy(_._1).filter((h, _) => r.handlers.isEmpty || r.handlers.contains(h))
      .flatMap { (handler, all) =>
        val recent = all.takeRight(r.lastJobs.max(1))
        val hits = recent.flatMap(c => c.problems.distinct.collect {
          case (kind, path) if kind != DriftKind.Unexpected => (kind, path, c.at)
        })
        hits.groupBy(h => (h._1, h._2)).toList.sortBy(_._1._2).flatMap { case ((kind, path), hs) =>
          val share = hs.size * 100.0 / recent.size
          Option.when(recent.size >= r.minJobs && share >= r.percent) {
            val since = Messages.stamp(hs.map(_._3).min).drop(11)
            val what = kind match
              case DriftKind.Missing     => "missing"
              case DriftKind.TypeChanged => "of another type"
              case DriftKind.NotNullable => "null"
              case DriftKind.Unexpected  => "unexpected"
            signal(r, Map("project" -> s.project, "handler" -> handler, "field" -> path),
              f"Payload for $handler changed: field `$path` $what in $share%.0f%% of the last " +
                s"${recent.size} jobs since $since",
              s"${hs.size} of the newest ${recent.size} payloads of $handler have field $path " +
                s"$what (limit ${r.percent}%). See the schema page of $handler for the types " +
                "and versions.")
          }
        }
      }

  private def errorLabels(project: String, g: ErrorGroup): Map[String, String] =
    Map("project" -> project, "queue" -> g.queue, "handler" -> g.handler,
      "errorCode" -> g.errorClass, "error" -> g.id)

  private def errorWanted(r: AlertRule, g: ErrorGroup): Boolean =
    wanted(r, g.queue, g.handler) && (r.errorCodes.isEmpty || r.errorCodes.contains(g.errorClass))

  // A group seen for the first time, or a resolved one that failed again (regressed).
  private def newError(r: AlertRule, s: Snapshot): List[Signal] =
    s.newErrors.filter((g, _) => errorWanted(r, g)).map { (g, at) =>
      val again = g.regressedAt.contains(at)
      val title =
        if again then s"Error regressed in ${g.jobKind}: ${g.errorClass}"
        else s"New error in ${g.jobKind}: ${g.errorClass}"
      val detail = (if again then "Resolved before, failing again: " else "") +
        s"${g.message.take(300)} (${g.count} failed attempts, ${g.jobs} jobs; last job " +
        s"${short(g.lastJobId)})"
      signal(r, errorLabels(s.project, g), title, detail, jobs = g.recentJobs.take(5))
    }

  // An open group with at least minFailures failed attempts in the last windowMinutes.
  private def errorSpike(r: AlertRule, s: Snapshot): List[Signal] =
    val from = s.now - r.windowMinutes.toLong * 60000L
    s.errorGroups.filter((g, _) => errorWanted(r, g)).flatMap { (g, times) =>
      val n = times.count(_ > from)
      Option.when(n >= r.minFailures)(signal(r, errorLabels(s.project, g),
        s"Error spike in ${g.jobKind}: ${g.errorClass} failed $n times in ${r.windowMinutes} min",
        s"${g.message.take(300)} (limit ${r.minFailures} in ${r.windowMinutes} min; " +
          s"${g.count} failed attempts in all)", jobs = g.recentJobs.take(5)))
    }

  /** What is down in a cluster now, as keys for `downSince`. */
  def downKeys(c: ClusterOverview): Set[String] =
    c.nodes.filter(n => !n.reachable || !n.ready).map(n => s"node:${n.node}").toSet ++
      c.projects.filter(_.leader.isEmpty).map(p => s"project:${p.project}")

  def short(id: String): String = id.take(8)

  def duration(seconds: Long): String =
    if seconds < 90 then s"$seconds s"
    else if seconds < 5400 then s"${seconds / 60} min"
    else if seconds < 172800 then f"${seconds / 3600.0}%.1f h"
    else s"${seconds / 86400} days"
