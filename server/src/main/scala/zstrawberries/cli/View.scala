// How the command line tool shows queues, jobs, timelines and topics.
package zstrawberries.cli

import zstrawberries.model.Words.{count, verb}
import zio.json.*
import zio.json.ast.Json
import zstrawberries.cli.Table.*
import zstrawberries.model.*

object View:
  def queues(list: List[QueueInfo]): String =
    val table = render(
      List("QUEUE", "LIMIT", "WHEN FULL", "LANES", "RATE", "MEMORY", "RUNNING", "WAITING", "WAITING PER LANE", "JOBS"),
      list.map { q =>
        val c = q.config
        val name = c.name + (if c.external then " (external)" else "") +
          (if q.paused then " (paused)" else "")
        List(name, c.capacity.fold("unbounded")(_.toString),
          c.strategy.toString, c.partitions.toString,
          c.rateLimit.fold("-")(_.describe),
          c.memoryMb.fold("-")(mb => s"${PayloadSize.describe(q.waitingBytes)} of $mb MB"),
          q.running.toString, q.waiting.toString, q.lanes.mkString(" "),
          q.counts.toList.sortBy(_._1).map((s, n) => s"$s $n").mkString(", "))
      }
    )
    val notes = list.flatMap(q => q.saturation.flatMap(_.hint).map(h => s"${q.config.name}: $h")) ++
      list.filter(_.stuck > 0)
        .map(q => s"${q.config.name}: ${count(q.stuck, "stuck job")} (see busy)")
    if notes.isEmpty then table else table + "\n\nhints:\n" + notes.map("  " + _).mkString("\n")

  /** "3 waiting, 1 running" */
  def waitingText(q: QueueInfo): String = s"${q.waiting} waiting, ${q.running} running"

  /** The Busy view: one row per running job, longest running first. */
  def busy(r: BusyReport): String =
    def mb(n: Long) = if n <= 0 then "-" else f"${n / 1024.0 / 1024.0}%.1f MB"
    def took(ms: Long) =
      val s = ms / 1000
      if s < 60 then s"${s}s"
      else if s < 3600 then f"${s / 60}m ${s % 60}%02ds"
      else f"${s / 3600}h ${s % 3600 / 60}%02dm"
    val head = s"${count(r.jobs.size, "job")} running" +
      (if r.nodes.size > 1 then s" on ${count(r.nodes.count(_.answered), "node")}" else "")
    val missing = r.nodes.filterNot(_.answered).map(n =>
      s"node ${n.node} did not answer (${n.message.getOrElse("no reason")}): its jobs are missing")
    val paused = Option.when(r.pausedQueues.nonEmpty)(
      "paused queues: " + r.pausedQueues.map(p => s"${p.project}/${p.queue}").mkString(", "))
    val table =
      if r.jobs.isEmpty then "no job is running"
      else render(
        List("JOB", "PROJECT", "QUEUE", "HANDLER", "NODE", "STARTED", "RUNNING", "ATTEMPT", "CPU",
          "MEMORY", "DOING"),
        r.jobs.map(j => List(j.id.take(8), j.project, j.queue, j.handler,
          j.node + j.worker.fold("")(w => s" ($w)"), date(j.startedAt),
          took(j.runningMillis), s"${j.attempt}/${j.maxAttempts}", s"${j.cpuMillis} ms",
          mb(j.memoryBytes),
          (if j.stuck then s"STUCK, idle ${took(j.idleSeconds * 1000)}: " else "") +
            j.activity.map(_.take(50)).getOrElse("-"))))
    val stuck = Option.when(r.jobs.exists(_.stuck))(
      s"${count(r.jobs.count(_.stuck), "job")} stuck (no activity for longer than its limit): " +
        "stop it, or `z-strawberries kill ID` if it does not respond")
    (List(head) ++ missing ++ paused.toList ++ stuck.toList ++ List("", table)).mkString("\n")

  /** The pull workers of a project (docs/workers.md). */
  def pullWorkers(list: List[ExternalWorker]): String =
    if list.isEmpty then "no pull worker has called lately"
    else
      render(
        List("WORKER", "QUEUES", "LAST SEEN", "WAITING", "JOBS"),
        list.map(w => List(w.name, w.queues.mkString(", "), date(w.lastSeenAt),
          if w.polling then "yes" else "no",
          if w.jobs.isEmpty then "-"
          else w.jobs.map(j => s"${j.id.take(8)} ${j.handler}").mkString(", ")))
      )

  def org(o: OrgInfo): String =
    val where = if o.cluster then "cluster" else "single server"
    s"organization ${o.name} (${o.title}), $where, ${count(o.projects.size, "project")}\n\n${projects(o.projects)}"

  def projects(list: List[ProjectInfo]): String =
    render(
      List("PROJECT", "TITLE", "JOBS", "UNFINISHED", "RUNNING", "LEADER", "QUEUES"),
      list.map(p => List(p.name, p.title, p.jobs.toString, p.unfinished.toString, p.running.toString,
        p.leader.getOrElse("-"), p.queues.map(_.name).mkString(", ") match { case "" => "-"; case s => s }))
    )

  def project(p: ProjectInfo): String =
    val head = List(
      "project"    -> p.name,
      "title"      -> p.title,
      "created"    -> date(p.createdAt),
      "jobs"       -> s"${p.jobs} (${p.unfinished} unfinished, ${p.running} running)",
      "queues from" -> (if p.builtIn then "the server's code" else "this project's settings"),
      "leader"     -> p.leader.getOrElse("this server")
    ).map((k, v) => s"${k.padTo(12, ' ')}$v").mkString("\n")
    val queues = render(
      List("QUEUE", "LANES", "LIMIT", "WHEN FULL", "ATTEMPTS", "BACKOFF", "TIMEOUT", "KEY FIELD", "RATE",
        "MAX PAYLOAD", "MEMORY", "RUNTIME", "STUCK AFTER"),
      p.queues.map(q => List(q.name, q.partitions.toString, q.capacity.fold("unbounded")(_.toString),
        q.strategy.toString, q.maxAttempts.toString, s"${q.backoffMillis} ms", s"${q.timeoutSeconds} s",
        q.keyField.getOrElse("-"), q.rateLimit.fold("-")(_.describe), q.maxPayloadKb.fold("-")(kb => s"$kb KB"),
        q.memoryMb.fold("-")(mb => s"$mb MB"), q.maxRuntimeSeconds.fold("-")(s => s"$s s"),
        q.stuckAfterSeconds.fold("-")(s => s"$s s")))
    )
    s"$head\n\n$queues"

  def jobs(list: List[Job]): String =
    render(
      List("ID", "QUEUE", "HANDLER", "STATUS", "PRIORITY", "PROGRESS", "KEY", "UPDATED"),
      list.map(j => List(short(j.id), j.queue, j.handler, j.status.toString, j.priority.toString,
        progress(j), j.key.getOrElse("-"), date(j.updatedAt)))
    )

  def job(d: JobDetails): String =
    val j = d.job
    val fields = List(
      "id"       -> j.id,
      "queue"    -> j.queue,
      "handler"  -> j.handler,
      "status"   -> j.status.toString,
      "progress" -> progress(j),
      "attempts" -> j.attempts.toString,
      "priority" -> Priority.describe(j.priority),
      "key"      -> j.key.getOrElse("-"),
      "unique"   -> j.unique.fold("-")(u => s"${u.key} (held ${u.describe})"),
      "runtime"  -> j.maxRuntimeSeconds.fold("-")(s => s"at most $s s over all attempts"),
      "stuck"    -> j.stuckAfterSeconds.fold("-")(s => s"after $s s without activity"),
      "payload"  -> j.payload.toList.sortBy(_._1).map((k, v) => s"$k=$v").mkString(" "),
      "parent"   -> j.parentId.getOrElse("-"),
      "schedule" -> when(j),
      "error"    -> j.error.fold("-")(e => j.errorCode.fold(e)(c => s"$c: $e")),
      "once key" -> j.idempotencyKey.getOrElse("-"),
      "created"  -> date(j.createdAt),
      "updated"  -> date(j.updatedAt)
    ).filterNot((_, v) => v == "-" || v.isEmpty)
    val head    = fields.map((k, v) => s"${k.padTo(9, ' ')} $v").mkString("\n")
    val effects = render(List("#", "KIND", "NAME", "TIME", "OK", "UNDO"),
      d.sideEffects.map(s => List(s.seq.toString, s.kind, s.name, s"${s.durationMs} ms",
        if s.ok then "yes" else "no", undo(s.undo, j.status))))
    val timeline = if d.timeline.isEmpty then "(none)" else d.timeline.map(event).mkString("\n")
    val children = render(List("ID", "HANDLER", "STATUS"),
      d.children.map(c => List(short(c.id), c.handler, c.status.toString)))
    val rules = j.retry.map(r => s"  ${RetryRule.describe(r)}").mkString("\n")
    val saved = render(List("STEP OR KEY", "SAVED VALUE"),
      Checkpoints.inOrder(j.checkpoints).map((k, v) => List(k.stripPrefix("step:"), v.take(60))))
    (List(head) ++
      Option.when(j.retry.nonEmpty)(s"Retry rules of this job (before the queue's)\n$rules") ++
      Option.when(j.checkpoints.nonEmpty)(s"Saved progress (a retry starts after it)\n$saved") ++
      List(s"Side effects\n$effects", s"Timeline\n$timeline") ++
      Option.when(d.children.nonEmpty)(s"Children\n$children")).mkString("\n\n")

  // The same words as the dashboard: "-" when a job reports no progress.
  private def progress(j: Job): String =
    if j.progress == 0 && j.status != JobStatus.Running then "-" else s"${j.progress}%"

  // As the dashboard says it: a Pending undo on a running job can still happen (by stop);
  // on an ended job nothing is waiting, the side effect was kept.
  private def undo(u: UndoStatus, status: JobStatus): String = u match
    case UndoStatus.NotNeeded  => "nothing to undo"
    case UndoStatus.Pending    => if status == JobStatus.Running then "can be undone" else "kept"
    case UndoStatus.Undone     => "undone"
    case UndoStatus.UndoFailed => "undo failed"

  def event(e: TimelineEvent): String =
    s"${time(e.at)}  ${short(e.jobId)}  ${e.kind.toString.padTo(18, ' ')} ${e.message}"

  def enqueued(j: Job): String =
    s"${j.id}  ${j.status}${if j.status == JobStatus.Scheduled then s" (${when(j)})" else ""}\n" +
      s"follow it with: z-strawberries watch ${short(j.id)}"

  def scheduled(list: List[Job]): String =
    render(List("ID", "QUEUE", "HANDLER", "WHEN"),
      list.sortBy(_.runAt.getOrElse(Long.MaxValue)).map(j => List(short(j.id), j.queue, j.handler, when(j))))

  def topics(list: List[TopicInfo]): String =
    render(List("TOPIC", "SUBSCRIBER", "QUEUE", "HANDLER"),
      list.flatMap { t =>
        if t.subscribers.isEmpty then List(List(t.name, "-", "-", "-"))
        else t.subscribers.map(s => List(t.name, s.name, s.queue, s.handler))
      })

  def topic(t: TopicInfo): String =
    val head = s"${t.name}${if t.description.isEmpty then "" else s"  ${t.description}"}"
    val subs = render(List("SUBSCRIBER", "QUEUE", "HANDLER", "EXTRA"),
      t.subscribers.map(s => List(s.name, s.queue, s.handler,
        if s.extra.isEmpty then "-" else s.extra.toList.sortBy(_._1).map((k, v) => s"$k=$v").mkString(" "))))
    s"$head\n\n$subs"

  def published(r: PublishResponse): String =
    if r.subscribers.isEmpty then
      s"published to ${r.topic}, but it has no subscribers: the event created no jobs\n" +
        s"add one with: z-strawberries subscribe ${r.topic} NAME QUEUE HANDLER"
    else s"published to ${r.topic}: one job for each of ${r.subscribers.mkString(", ")}"

  def topicDetails(d: TopicDetails): String =
    s"${topic(d.topic)}\n\nRecent jobs\n${jobs(d.jobs)}"

  def quiet(s: QuietState): String =
    val jobs = if s.running == 1 then "1 job" else s"${s.running} jobs"
    val state =
      if !s.quiet then s"working: jobs start as usual ($jobs running)"
      else if s.running == 0 then "quiet: no new job starts and none is running; safe to restart"
      else s"quiet: no new job starts; $jobs still running"
    if s.pausedQueues.isEmpty then state
    else s"$state\npaused queues: ${s.pausedQueues.mkString(", ")}"

  def system(s: SystemInfo, queues: List[QueueInfo]): String =
    def bytes(n: Long): String =
      val units = List("B", "KB", "MB", "GB", "TB")
      var value = n.toDouble
      var unit  = 0
      while value >= 1024 && unit < units.size - 1 do
        value /= 1024
        unit += 1
      if unit == 0 then s"$n B" else f"$value%.1f ${units(unit)}"
    def pct(x: Double) = f"${x * 100}%.1f%%"
    val up      = (s.now - s.startedAt) / 1000
    val uptime  = f"${up / 86400}d ${up % 86400 / 3600}%02dh ${up % 3600 / 60}%02dm"
    val workers = queues.map(_.config.partitions).sum
    val busy    = queues.map(q => q.running.min(q.config.partitions)).sum
    val facts = List(
      "Server"  -> s"${s.mode}, version ${s.version}, up $uptime",
      "Host"    -> s"${s.host}, process ${s.pid}",
      "Java"    -> s.java,
      "System"  -> s"${s.os}, ${s.cpus} cores",
      "Workers" -> s"$workers total, $busy busy, ${workers - busy} idle, ${queues.map(_.waiting).sum} jobs waiting",
      "CPU"     -> (s"${pct(s.current.cpu)} this server, ${pct(s.current.systemCpu)} machine" +
                     (if s.loadAverage >= 0 then f", load ${s.loadAverage}%.2f" else "")),
      "Memory"  -> s"heap ${bytes(s.heapUsed)} of ${bytes(s.heapMax)} (committed ${bytes(s.heapCommitted)}), other ${bytes(s.nonHeapUsed)}",
      "Threads" -> s"${s.threads} live, peak ${s.peakThreads}; GC ${s.gcCount} runs, ${s.gcMillis} ms",
      "Storage" -> s"log ${bytes(s.dataBytes)} in ${s.dataDir}; disk ${bytes(s.diskFree)} free of ${bytes(s.diskTotal)}"
    )
    val width = facts.map(_._1.length).max
    facts.map((k, v) => s"${k.padTo(width, ' ')}  $v").mkString("\n")

  def drain(d: zstrawberries.cluster.ClusterRoutes.DrainState): String =
    val what = if d.leading.isEmpty then "leads nothing" else s"leads ${d.leading.mkString(", ")}"
    s"node ${d.node}: ${if d.draining then "draining" else "not draining"}, $what"

  def cluster(text: String): String =
    text.fromJson[Json.Obj].toOption.fold(text)(_.fields.map((k, v) => s"${k.padTo(13, ' ')} ${plain(v)}").mkString("\n"))

  private def plain(v: Json): String = v match
    case Json.Str(s) => s
    case Json.Arr(a) => a.map(plain).mkString(", ")
    case Json.Null   => "-"
    case other       => other.toJson

  private def when(j: Job): String =
    val zone = j.timeZone.getOrElse("UTC")
    List(
      j.cron.map(c => s"cron '$c' ($zone)"),
      j.everySeconds.map(s => s"every $s s"),
      j.runAt.map(t => s"next ${date(t)}" + j.timeZone.filter(_ != java.time.ZoneId.systemDefault.getId).fold("") { z =>
        val there = java.time.Instant.ofEpochMilli(t).atZone(java.time.ZoneId.of(z))
        s" (${java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm").format(there)} $z)"
      })
    ).flatten.mkString(", ")

  def rescheduled(j: Job): String = s"job ${j.id} rescheduled: ${when(j)}"

  /** "z-strawberries-backup-all-2026-12-14-1605.json" */
  def backupFile(b: Backup): String =
    val at = java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd-HHmm")
      .format(java.time.Instant.ofEpochMilli(b.createdAt).atZone(java.time.ZoneId.systemDefault()))
    s"z-strawberries-backup-${b.queue.getOrElse("all")}-$at.json"

  def backupSummary(b: Backup): String =
    val byStatus = b.jobs.groupBy(_.status.toString).toList.sortBy(_._1).map((s, l) => s"$s ${l.size}").mkString(", ")
    val topics   = b.topics.fold("")(t => s", ${t.size} topics")
    s"backup of ${b.queue.fold("the whole server")(q => s"queue $q")} made ${date(b.createdAt)} " +
      s"(version ${b.version}): ${b.jobs.size} jobs${if byStatus.isEmpty then "" else s" ($byStatus)"}, " +
      s"${b.timeline.size} events, ${b.sideEffects.size} side effects$topics"

  def scripts(info: ScriptsInfo): String =
    val state =
      if info.enabled then "scripts: on"
      else "scripts: off (start the server with ZSTRAWBERRIES_SCRIPTS=on to run them)"
    val found = info.runtimes.map(r => s"  ${r.language.toString.padTo(10, ' ')} ${r.command.padTo(8, ' ')} " +
      r.version.getOrElse("not found")).mkString("\n")
    val list = render(
      List("WORKER", "LANGUAGE", "TIMEOUT", "MEMORY", "UPDATED", "DESCRIPTION"),
      info.workers.map(w => List(w.name, w.language.toString, s"${w.timeoutSeconds} s",
        w.memoryMb.fold("-")(mb => s"$mb MB"), date(w.updatedAt),
        if w.description.isEmpty then "-" else w.description))
    )
    s"$state\nlanguages:\n$found\n\n$list"

  def script(w: ScriptWorker): String =
    val head = List(
      "worker"      -> w.name,
      "language"    -> w.language.toString,
      "timeout"     -> s"${w.timeoutSeconds} s",
      "memory"      -> w.memoryMb.fold("no limit")(mb => s"$mb MB"),
      "description" -> (if w.description.isEmpty then "-" else w.description),
      "updated"     -> date(w.updatedAt)
    ).map((k, v) => s"${k.padTo(12, ' ')}$v").mkString("\n")
    s"$head\n\n${w.code}"

  def scriptTest(r: ScriptTestResult): String =
    val head = (if r.ok then "ok" else "failed") +
      r.exitCode.fold(", no exit code")(c => s", exit code $c") + s", ${r.millis} ms" +
      r.progress.fold("")(p => s", progress $p%") + r.errorCode.fold("")(c => s", error code $c") +
      (if r.peakRssBytes > 0 then s", peak memory ${memory(r.peakRssBytes)}" else "") +
      (if r.cpuMillis > 0 then s", CPU ${cpu(r.cpuMillis)}" else "")
    val lines = if r.output.isEmpty then "(no output)" else r.output.mkString("\n")
    s"$head${r.error.fold("")(e => s"\nerror: $e")}\n\n$lines"

  def overview(o: PayloadOverview): String =
    val head = s"${o.format} file: ${count(o.rows, "row")}, ${count(o.columns.size, "column")}" +
      (if o.duplicates > 0 then s", ${count(o.duplicates, "duplicate")}" else "")
    val cols = render(
      List("COLUMN", "FILLED", "DISTINCT", "SAMPLES"),
      o.columns.map(c => List(c.name, s"${c.filled}/${o.rows}", c.distinct.toString,
        c.samples.map(v => if v.length > 30 then v.take(27) + "..." else v).mkString(", ")))
    )
    val problems = if o.problems.isEmpty then "no problems found" else o.problems.map("warning: " + _).mkString("\n")
    s"$head\n\n$cols\n\n$problems"

  def layouts(all: List[RedisLayout]): String =
    render(List("LAYOUT", "SOURCES", "DESCRIPTION"),
      all.map(l => List(l.name, l.sources.map(_.key).mkString(" "), l.description)))

  def migration(s: MigrationScan, req: MigrationRequest, r: MigrationResult): String =
    val sources = render(List("SOURCE", "TYPE", "STATE", "KEYS", "JOBS", "NOT JOBS"),
      s.sources.zip(req.layout.sources).map((f, src) =>
        List(f.key, src.kind, f.state.toString, f.keys.toString, f.jobs.toString, f.unreadable.toString)))
    val queues = render(List("QUEUE", "WAITING", "SCHEDULED", "RETRY", "ACTIVE", "GOES TO"),
      s.queues.map(q => List(q.name) ++ SourceState.values.toList.map(k => q.counts.getOrElse(k.toString, 0).toString) ++
        List(req.queues.get(q.name).orElse(q.target).getOrElse("(not here: map it with --queues)"))))
    val handlers = render(List("HANDLER", "JOBS", "RUNS AS"),
      s.handlers.map(h => List(h.name, h.jobs.toString,
        req.handlers.get(h.name).orElse(h.target).getOrElse("(not here: map it with --handlers)"))))
    val skipped = r.skippedWhy.toList.sortBy(-_._2).map((why, n) => s"  $n: $why")
    List(s"${s.layout} layout at ${s.server}: ${count(s.total, "job")}", sources, queues, handlers).mkString("\n\n") +
      s.notes.map("\nnote: " + _).mkString +
      (if skipped.nonEmpty then "\n\nskipped:\n" + skipped.mkString("\n") else "") +
      "\n\n" + r.message

  def importPlan(r: BulkEnqueue): String =
    val start = r.runAt.map(t => s"at ${date(t)}").orElse(r.delaySeconds.map(d => s"in $d s")).getOrElse("now")
    val spread = r.spreadSeconds.filter(_ > 0).fold("")(s =>
      f", spread over $s s (about ${r.payloads.size * 60.0 / s}%.1f a minute)")
    s"${count(r.payloads.size, "job")} into ${r.queue}, handler ${r.handler}, starting $start$spread" +
      r.keyField.fold("")(k => s", partition key from $k") + r.idempotencyPrefix.fold("")(p => s", once (keys $p-N)") + "."

  def bulkResult(r: BulkResult, queue: String): String =
    val times = (r.firstRunAt, r.lastRunAt) match
      case (Some(a), Some(b)) if a != b => s"\nfirst runs at ${date(a)}, last at ${date(b)}"
      case _                            => ""
    val old = if r.existing > 0 then s"; ${count(r.existing, "row")} already had a job and ${verb(r.existing, "was", "were")} skipped" else ""
    val batch = r.batchId.fold(s"see them with: z-strawberries jobs --queue $queue")(b =>
      s"batch $b; follow it with: z-strawberries batch $b")
    s"enqueued ${count(r.enqueued, "job")}$old$times\n$batch"

  def batches(list: List[BatchInfo]): String =
    if list.isEmpty then "no batches yet (a file import or a bulk enqueue makes one)"
    else render(
      List("BATCH", "NAME", "QUEUE", "HANDLER", "PROGRESS", "SUCCEEDED", "FAILED", "STATE", "CREATED"),
      list.map(b => List(b.id, b.name, b.queue, b.handler, s"${b.finished}/${b.total}", b.succeeded.toString,
        b.failed.toString, if b.done then "done" else "running", date(b.createdAt)))
    )

  def batch(b: BatchInfo): String =
    val percent = if b.total == 0 then 100 else b.finished * 100 / b.total
    val head = List(
      "batch"     -> b.id,
      "name"      -> b.name,
      "jobs"      -> s"${count(b.total, "job")} in ${b.queue}, handler ${b.handler}",
      "progress"  -> s"${b.finished} of ${b.total} ended ($percent%): ${b.succeeded} succeeded, ${b.failed} did not",
      "by status" -> b.counts.toList.sortBy(_._1).map((s, n) => s"$s $n").mkString(", "),
      "created"   -> date(b.createdAt),
      "ended"     -> b.endedAt.fold("not yet")(date),
      "when done" -> b.onComplete.fold("-")(c => s"${c.handler} in ${c.queue}" +
                       b.callbackJobId.fold(" (not yet)")(id => s" (job ${short(id)})"))
    ).map((k, v) => s"${k.padTo(11, ' ')}$v").mkString("\n")
    val next = if b.failed > 0 then s"\n\nrun the ${b.failed} again with: z-strawberries batch retry ${b.id}" else ""
    head + next

  def retried(r: RetryResult): String =
    val list = if r.ids.isEmpty then "" else "\n" + r.ids.map(short).mkString(" ") +
      (if r.retried > r.ids.size then " ..." else "")
    r.message + list + (if r.dryRun && r.retried > 0 then "\nAdd --yes to run them again." else "")


  /** The jobs that used the most CPU, memory (script workers) and allocation (Scala
    * handlers): every list, or only `by` (cpu, memory or allocated). */
  def top(t: TopUsage, by: Option[String], onlyRunning: Boolean): String =
    val what = if onlyRunning then "running jobs" else "jobs"
    if t.cpu.isEmpty && t.memory.isEmpty && t.allocated.isEmpty then
      s"no $what measured yet (a job is measured while it runs)"
    else
      def table(rows: List[JobUsageRow], column: String, amount: JobUsageRow => String) =
        render(
          List("ID", "QUEUE", "HANDLER", "STATUS", column),
          rows.map(r => List(short(r.id), r.queue, r.handler,
            if r.running then s"${r.status} *" else r.status.toString, amount(r)))
        )
      val lists = List(
        ("cpu", "Most CPU", t.cpu, table(t.cpu, "CPU", r => cpu(r.cpuMillis))),
        ("memory", "Most memory (script workers: peak resident memory)", t.memory,
          table(t.memory, "PEAK MEMORY", r => memory(r.peakRssBytes))),
        ("allocated", "Most allocated (Scala handlers: bytes allocated in the server)", t.allocated,
          table(t.allocated, "ALLOCATED", r => memory(r.allocatedBytes)))
      ).filter((key, _, _, _) => by.forall(_ == key))
      val head  = s"${count(t.measured, "job")} measured, ${t.running} running now"
      val parts = lists.map((_, title, _, text) => s"$title\n$text")
      val live  = if lists.exists(_._3.exists(_.running)) then "* still running: what it used so far" else ""
      val note  = List(live,
        if t.jvmMeasured then "" else "note: this JVM can not measure Scala handlers; only script workers are shown")
        .filter(_.nonEmpty).mkString("\n")
      ((head :: parts) ++ Option.when(note.nonEmpty)(note)).mkString("\n\n")

  /** 850 ms, 1.2 s, 3.5 min, 2.1 h */
  def cpu(ms: Long): String =
    if ms < 1000 then s"$ms ms"
    else if ms < 60000 then f"${ms / 1000.0}%.1f s"
    else if ms < 3600000 then f"${ms / 60000.0}%.1f min"
    else f"${ms / 3600000.0}%.1f h"

  /** 900 B, 12 KB, 140 MB, 1.5 GB: one decimal below 10, none above. */
  def memory(n: Long): String =
    val units = List("B", "KB", "MB", "GB", "TB")
    var value = n.toDouble
    var unit  = 0
    while value >= 1024 && unit < units.size - 1 do
      value /= 1024
      unit += 1
    if unit == 0 then s"$n B" else if value < 10 then f"$value%.1f ${units(unit)}" else f"$value%.0f ${units(unit)}"


