// The command line tool: everything the dashboard does, from a terminal.
//   z-strawberries jobs --status Running
//   z-strawberries job 1cf0d6ef
//   z-strawberries stop 1cf0d6ef
//   z-strawberries watch 1cf0d6ef        (live timeline)
// Without a command, `z-strawberries` starts the server (see Main).
package zstrawberries.cli

import java.time.{LocalDateTime, ZoneId}
import zio.*
import zio.http.Client
import zio.json.*
import zio.json.ast.Json
import zstrawberries.cluster.ClusterRoutes
import zstrawberries.model.*

object Cli:
  val usage: String =
    """Usage: z-strawberries <command> [arguments] [--url URL] [--project NAME] [--json]
      |       z-strawberries            start the server
      |
      |Jobs
      |  jobs [--queue Q] [--status S] [--batch B] [--search TEXT] [--priority P] [--limit N]
      |          [--offset N]                        newest jobs first (--offset N skips the
      |                                              newest N, for the next page)
      |  job ID                                      details: side effects, timeline, children
      |  watch [ID]                                  live timeline of one job or of all jobs
      |  enqueue QUEUE HANDLER [k=v ...] [--key K] [--delay SEC] [--at "YYYY-MM-DD HH:MM"]
      |          [--every SEC] [--cron "M H D M W"] [--tz ZONE]
      |          [--idempotency-key K] [--retry RULES] [--priority P]
      |          [--unique KEY | --unique-fields F,...] [--unique-scope queued|active|window]
      |          [--unique-window SEC] [--on-conflict reject|existing]
      |          [--max-runtime SEC] [--stuck-after SEC]
      |                                              enqueue or schedule a job
      |  reschedule ID (--delay SEC | --at "YYYY-MM-DD HH:MM" | --every SEC | --cron "M H D M W")
      |          [--tz ZONE]                         give a scheduled job a new time
      |  run-now ID                                  run a scheduled job now (a recurring one
      |                                              gets one extra run and keeps its schedule)
      |  stop ID                                     interrupt and revert its side effects
      |  interrupt ID                                interrupt and keep its side effects
      |  kill ID                                     force kill a job that does not respond:
      |                                              it fails at once (code killed) and is not
      |                                              run again; its fiber may still finish a
      |                                              side effect it had started
      |  delete ID                                   delete a job that is not running
      |  retry ID                                    run an ended job again (it keeps its saved
      |                                              steps, so it goes on where it stopped)
      |  retry [--queue Q] [--handler H] [--code C] [--batch B] [--status S,...] [--yes]
      |                                              run many ended jobs again (Failed unless
      |                                              --status); without --yes only counts them
      |  batches                                     bulk enqueues (file imports) and their progress
      |  batch ID                                    one batch: its jobs by status, its callback
      |  batch retry ID                              run its unsuccessful jobs again
      |  scheduled                                   jobs waiting for their time
      |  top [--limit N] [--running] [--queue Q] [--by cpu|memory|allocated]
      |                                              jobs that used the most CPU, script workers
      |                                              that held the most memory, Scala handlers
      |                                              that allocated the most (running ones so
      |                                              far); every list unless --by
      |
      |Server
      |  busy [--project P]                          running jobs of every project (in a cluster,
      |                                              of every node), longest first: node, start,
      |                                              attempt, newest timeline line, CPU, memory
      |  queues                                      queues, lanes and job counts, paused queues
      |                                              and scaling hints
      |  queue pause NAME                            start no job of queue NAME (running ones end,
      |                                              new ones wait); kept across restarts
      |  queue resume NAME                           its jobs start again
      |  handlers                                    job handler names
      |  workers                                     pull workers of the project: their queues,
      |                                              when last seen, the jobs they hold
      |  cluster                                     this node's role in a cluster
      |  node drain [ID] [--wait] [--timeout SEC]    hand every project node ID (default: the
      |                                              node called) leads to other nodes, then
      |                                              lead nothing; running jobs may end first
      |                                              (up to the server's shutdown timeout);
      |                                              --wait returns when it leads nothing, exit
      |                                              1 if it still leads after --timeout (300)
      |  node undrain [ID]                           let the node lead projects again
      |  node [ID]                                   is the node draining, what it leads
      |  system                                      server, workers and resource usage
      |  quiet [--wait] [--timeout SEC]              start no new job, let running ones end (before
      |                                              a restart); --wait returns when none runs,
      |                                              exit 1 if some still run after --timeout
      |                                              (default 300)
      |  quiet status                                is the server quiet, how many jobs run,
      |                                              which queues are paused
      |  resume                                      end quiet mode: jobs start again
      |
      |Assistant (needs ANTHROPIC_API_KEY on the server; see docs/ai.md)
      |  ask "QUESTION"                              ask about jobs, queues and servers in plain
      |                                              language; shows the tools it used
      |
      |Organization and projects (every project has its own queues, jobs, topics and memory)
      |  org                                         this server's organization and its projects
      |  projects                                    projects with their queues and job counts
      |  project NAME                                one project and its queues
      |  project create NAME [--title TEXT] [--queues SPEC]
      |                                              create a project (it starts at once)
      |  project update NAME [--title TEXT] [--queues SPEC]
      |                                              new title, or replace all its queues
      |  project delete NAME --yes                   remove a project with its jobs
      |  queue add NAME [--partitions N] [--attempts N] [--backoff MS] [--timeout SEC]
      |          [--capacity N] [--strategy BackPressure|Dropping|Sliding] [--key-field F]
      |          [--rate JOBS/SEC] [--max-payload-kb N] [--memory-mb N] [--max-runtime SEC]
      |          [--stuck-after SEC] [--kill-after SEC] [--aging SEC] [--hosts H1,H2]
      |          [--external true|false]
      |                                              add a queue to the project of --project;
      |                                              --rate 100/60 starts at most 100 jobs a
      |                                              minute, --memory-mb limits its waiting jobs,
      |                                              --hosts: its jobs wait while one of these
      |                                              hosts' circuits is open, --external true:
      |                                              pull workers lease its jobs, the server
      |                                              runs none (docs/workers.md)
      |  queue update NAME [the options of queue add] change only the options given, at once:
      |                                              no restart, running jobs go on ("none"
      |                                              removes a rate, memory or runtime limit)
      |  queue remove NAME                           remove a queue without unfinished jobs
      |
      |Script workers (job handlers written in JavaScript, Python or Ruby)
      |  scripts                                     script workers and the languages found
      |  script NAME                                 one script worker with its code
      |  script create NAME --file FILE [--lang javascript|python|ruby]
      |          [--description TEXT] [--timeout SEC] [--memory-mb N]
      |                                              create one; jobs can use NAME as handler;
      |                                              a run over --memory-mb is stopped
      |  script update NAME [--file FILE] [--lang L] [--description TEXT] [--timeout SEC]
      |          [--memory-mb N (0: no limit)]
      |                                              change its code or settings
      |  script delete NAME --yes                    remove it (not while jobs use it)
      |  script test NAME [k=v ...] [--file FILE [--lang L]]
      |                                              run it once with a payload, see its output
      |
      |Import (one job per row of a CSV or JSON file; for one job that reads a whole large
      |file, see the stream_import handler in docs/stream-imports.md)
      |  import FILE --queue Q --handler H [--key-field F] [--at "YYYY-MM-DD HH:MM" | --delay SEC]
      |          [--spread SEC] [--once PREFIX] [--name TEXT] [--on-complete QUEUE/HANDLER] [--yes]
      |                                              shows an overview of the file; with --yes
      |                                              enqueues one job per row, as one batch
      |                                              (--on-complete runs once when all ended)
      |""".stripMargin + Tail.usage + "\n" + """
      |
      |Copy jobs in from another job system that keeps them in Redis (Redis is only read)
      |  migrate layouts                             layouts that come with the server
      |  migrate layout NAME                         one as JSON, to start your own from
      |  migrate REDIS_URL --from sidekiq|bull|resque|LAYOUT.json [--queues old=new,...]
      |          [--handlers old=new,...] [--states waiting,scheduled,retry,active] [--yes]
      |                                              shows what is there and what would be
      |                                              copied; with --yes copies (again: only new)
      |
      |Backup
      |  backup [--queue Q] [--out FILE]             save everything (or one queue) to a file
      |  restore FILE [--queue Q] --yes              make the server (or one queue) exactly as
      |                                              in the backup; what is there now goes
      |  backups [list]                              off-site backups to S3: settings, last
      |                                              result and this node's backups
      |  backups now                                 back up the data directory to S3 now
      |  backups verify ID|latest [--node N]         download a backup here, check every
      |                                              checksum and that its log can be read
      |  backups restore ID|latest --to DIR [--node N] [--no-check]
      |                                              rebuild a data directory from a backup
      |                                              (on this computer, with the server's
      |                                              S3 and encryption variables)
      |
      |Topics (the hub: one event, one job per subscriber)
      |  topics                                      all topics and their subscribers
      |  topic NAME                                  one topic and the newest jobs it created
      |  topic create NAME [--description TEXT]      create a topic
      |  topic describe NAME TEXT                    change its description
      |  topic delete NAME                           delete it and its subscribers
      |  subscribe TOPIC NAME QUEUE HANDLER [k=v ...]
      |                                              add a subscriber (k=v: extra payload values)
      |  resubscribe TOPIC NAME QUEUE HANDLER [k=v ...]
      |                                              change a subscriber
      |  unsubscribe TOPIC NAME                      remove a subscriber
      |  publish TOPIC [k=v ...]                     publish an event to a topic
      |""".stripMargin + "\n" + SecurityCli.usage + "\n\n" +
    """ID may be the first characters of a job id, as shown by `jobs`.
      |The server is $ZSTRAWBERRIES_URL (default http://localhost:8080). The API key is
      |$ZSTRAWBERRIES_API_KEY, or else the first of the server's own keys
      |($ZSTRAWBERRIES_API_KEYS / _FILE), so it works as is next to the server.
      |--retry is a list of rules by error code, separated by ";":
      |  CODE=retry[:N]   CODE=fail[:QUEUE/HANDLER]   CODE=fix:QUEUE/HANDLER[:N]
      |  for example "user_not_found=fix:default/create_customer;card_declined=fail;*=retry:5"
      |--idempotency-key: the same key again returns the same job, nothing new is enqueued.
      |--priority is 0 to 9 or low (0), normal (5, the default), high (7), critical (9);
      |higher starts first in its queue, and a waiting job gains a level per --aging seconds.
      |--unique KEY (or a key made of the handler and --unique-fields) is held by the job
      |while it waits (queued), until it has ended (active, the default) or for
      |--unique-window seconds (window); another enqueue of the key is refused (exit 1,
      |the holder's id) or, with --on-conflict existing, answers the holder.
      |--tz is a time zone like Asia/Tehran or Europe/Berlin for --at and --cron; --at
      |defaults to this computer's zone, --cron to UTC.
      |--project (or $ZSTRAWBERRIES_PROJECT) picks the project the job, queue, topic and
      |backup commands work on; without it they work on the built-in project "default".
      |--queues is a comma separated list of NAME[:LANES[:ATTEMPTS[:TIMEOUT_SEC]]], for
      |example "emails:4:3,billing:2,reports:1:1:900" (defaults: 1 lane, 3 attempts, 300 s).
      |--lang is taken from the file name (.js, .py, .rb) when not given. A script reads the
      |payload as JSON on stdin and prints "progress: N", "checkpoint: k=v" or
      |"error_code: CODE" lines; exit code 0 means success.
      |--spread SEC spreads the imported jobs evenly over that many seconds; --once PREFIX
      |gives row i the idempotency key PREFIX-i, so importing the file again adds nothing.
      |--json prints the server's raw answer, for scripts.""".stripMargin
      .replace("\nAssistant (needs",
        s"\nAlerts (see docs/alerts.md)\n${AlertsCli.usage}\n\nCircuit breakers per host " +
          s"(see docs/circuit-breaker.md)\n${CircuitsCli.usage}\n\nPayload schemas (see " +
          s"docs/schemas.md)\n${SchemaCli.usage}\n\nError groups and webhook signing (see " +
          s"docs/errors.md, docs/rails.md)\n${ErrorsCli.usage}\n\nAssistant (needs")
      .replace("\n\n--unique KEY", s"\n${ReplayCli.usage}\n\n--unique KEY")

  /** Runs one command and returns the process exit code. */
  def run(args: List[String], defaultUrl: String, serverKey: Option[String] = None): URIO[Client, Int] =
    val (options, flags, words) = parse(args)
    val url    = options.get("url").orElse(sys.env.get("ZSTRAWBERRIES_URL")).getOrElse(defaultUrl)
    // On the server's own machine (or container) the server's key works without setup.
    val key    = sys.env.get("ZSTRAWBERRIES_API_KEY").filter(_.nonEmpty).orElse(serverKey)
    val json   = flags.contains("json")
    val project = options.get("project").orElse(sys.env.get("ZSTRAWBERRIES_PROJECT")).filter(_.nonEmpty)
    ZIO.serviceWithZIO[Client] { client =>
      val api = CliApi(url, key, client, project)
      command(api, words, options, json, flags)
        .foldZIO(
          e => Console.printLineError(e.message).orDie.as(e.code),
          out => ZIO.when(out.nonEmpty)(Console.printLine(out).orDie).as(0)
        )
    }

  /** One console line, run on this server: the same commands and output as the command
    * line tool. Only these commands run (no shell); --url is ignored, the calls go to
    * `self` with the server's key, behind the same API key check as every other call. */
  def console(line: String, self: String, serverKey: Option[String], project: String = "default")
      : URIO[Client, ConsoleResponse] =
    words(line) match
      case Left(problem) => ZIO.succeed(ConsoleResponse(problem, 2))
      case Right(all) =>
        val args                   = all.dropWhile(_ == "z-strawberries")
        val (options, flags, cmd)  = parse(args)
        if cmd.headOption.contains("watch") then
          ZIO.succeed(ConsoleResponse("watch streams events; the dashboard console runs it itself", 2))
        else if cmd.headOption.contains("backups") &&
            cmd.take(2).lastOption.exists(Set("verify", "restore")) then
          ZIO.succeed(ConsoleResponse(
            "backups verify and restore run on your own computer, not in the console", 2))
        else if cmd.headOption.exists(Set("backup", "restore")) then
          ZIO.succeed(ConsoleResponse("backup and restore work with files: use the Backup page of the dashboard", 2))
        else if cmd.headOption.contains("tail") then
          ZIO.succeed(ConsoleResponse("tail follows a file on your own computer: run it there", 2))
        else if cmd.headOption.contains("import") then
          ZIO.succeed(ConsoleResponse("import works with files: use the Import page of the dashboard", 2))
        else if cmd.headOption.contains("circuit") && cmd.lift(1).contains("settings") &&
            !flags.contains("remove") then
          ZIO.succeed(ConsoleResponse(
            "saving settings reads a file: use the Circuits page of the dashboard", 2))
        else if cmd.headOption.contains("alerts") && cmd.contains("save") then
          ZIO.succeed(
            ConsoleResponse("saving reads a file: use the Alerts page of the dashboard", 2))
        else if cmd.headOption.contains("replay") && options.contains("payload") then
          ZIO.succeed(ConsoleResponse(
            "--payload reads a file on this computer: use the Replay section of the job page", 2))
        else if cmd.headOption.contains("schema") && cmd.lift(1).exists(Set("import", "edit")) then
          ZIO.succeed(ConsoleResponse("this reads a file: use the API or the command line", 2))
        else if options.contains("file") then
          ZIO.succeed(ConsoleResponse("--file reads a file on this computer: use the Workers page of the dashboard", 2))
        else
          ZIO.serviceWithZIO[Client] { client =>
            val in = options.getOrElse("project", project)
            command(CliApi(self, serverKey, client, Some(in)), cmd, options - "url", flags.contains("json"), flags)
              .fold(e => ConsoleResponse(e.message, e.code), out => ConsoleResponse(out, 0))
          }

  /** Splits a line into words like a shell: "a b" and 'a b' are one word, \ escapes. */
  def words(line: String): Either[String, List[String]] =
    val out     = List.newBuilder[String]
    val word    = StringBuilder()
    var inWord  = false
    var quote   = Option.empty[Char]
    var escaped = false
    line.foreach { c =>
      if escaped then { word += c; escaped = false; inWord = true }
      else if c == '\\' && !quote.contains('\'') then escaped = true
      else if quote.contains(c) then quote = None
      else if quote.isDefined then word += c
      else if c == '"' || c == '\'' then { quote = Some(c); inWord = true }
      else if c.isWhitespace then
        if inWord then { out += word.result(); word.clear(); inWord = false }
      else { word += c; inWord = true }
    }
    if quote.isDefined then Left(s"missing closing ${quote.get}")
    else
      if inWord || escaped then out += word.result()
      Right(out.result())

  private def command(api: CliApi, words: List[String], o: Map[String, String], json: Boolean,
      flags: Set[String] = Set.empty) =
    def raw(text: IO[CliError, String])(pretty: String => IO[CliError, String]) =
      if json then text else text.flatMap(pretty)
    words match
      case Nil | "help" :: _ => ZIO.succeed(usage)
      case "org" :: Nil =>
        raw(api.get("/org"))(t => api.as[OrgInfo](t).map(View.org))
      case "projects" :: Nil =>
        raw(api.get("/projects"))(t => api.as[List[ProjectInfo]](t).map(View.projects))
      case "project" :: "create" :: name :: Nil =>
        for
          queues <- ZIO.fromEither(queueSpecs(o.get("queues").getOrElse("")))
          out    <- raw(api.post("/projects", NewProject(name, o.get("title"), queues).toJson))(
                      t => api.as[ProjectInfo](t).map(p => s"project ${p.name} created\n\n${View.project(p)}"))
        yield out
      case "project" :: "update" :: name :: Nil =>
        for
          queues <- ZIO.foreach(o.get("queues"))(s => ZIO.fromEither(queueSpecs(s)))
          _      <- ZIO.when(queues.isEmpty && o.get("title").isEmpty)(ZIO.fail(CliError("give --title or --queues", 2)))
          out    <- raw(api.put(s"/projects/${enc(name)}", ProjectChange(o.get("title"), queues).toJson))(
                      t => api.as[ProjectInfo](t).map(p => s"project ${p.name} changed\n\n${View.project(p)}"))
        yield out
      case "project" :: "delete" :: name :: Nil =>
        if !flags.contains("yes") then
          ZIO.fail(CliError(s"this removes project $name with all its jobs, topics and log; add --yes to go on", 2))
        else raw(api.delete(s"/projects/${enc(name)}?confirm=${enc(name)}"))(t => api.as[Ack](t).map(_.message))
      case "project" :: name :: Nil =>
        raw(api.get(s"/projects/${enc(name)}"))(t => api.as[ProjectInfo](t).map(View.project))
      case "queue" :: ("add" | "remove" | "update") :: name :: Nil =>
        val verb = words(1)
        for
          project <- ZIO.fromOption(api.projectName).orElseFail(
                       CliError("say which project with --project NAME (or $ZSTRAWBERRIES_PROJECT)", 2))
          path     = s"/projects/${enc(project)}"
          now     <- api.get(path).flatMap(api.as[ProjectInfo])
          old      = now.queues.find(_.name == name)
          queues  <- (verb, old) match
                       case ("add", _) => ZIO.fromEither(queueOf(name, o)).map(q => now.queues :+ q)
                       case ("update", Some(q)) =>
                         ZIO.fromEither(queueOf(name, o, q))
                           .map(c => now.queues.map(x => if x.name == name then c else x))
                       case ("remove", Some(_)) => ZIO.succeed(now.queues.filterNot(_.name == name))
                       case _ => ZIO.fail(CliError(s"project $project has no queue '$name'"))
          done     = verb match
                       case "add"    => s"added to $project"
                       case "update" =>
                         s"of $project changed (at once, no restart; running jobs go on)"
                       case _        => s"removed from $project"
          out     <- raw(api.put(path, ProjectChange(None, Some(queues)).toJson))(
                       t => api.as[ProjectInfo](t)
                         .map(p => s"queue $name $done\n\n${View.project(p)}"))
        yield out
      case "queue" :: ("pause" | "resume") :: name :: Nil =>
        val verb = words(1)
        raw(api.post(s"/queues/${enc(name)}/$verb"))(t => api.as[QueueInfo](t).map(q =>
          if q.paused then s"queue ${q.config.name} paused: none of its jobs starts; running " +
            s"ones go on to their end, new ones wait (${View.waitingText(q)})"
          else s"queue ${q.config.name} resumed: its jobs start again (${View.waitingText(q)})"))
      case "busy" :: Nil =>
        // Every project unless --project is given on the command line (not from the environment).
        val only = o.get("project").fold("")(p => s"?project=${enc(p)}")
        raw(api.get(s"/busy$only"))(t => api.as[BusyReport](t).map(View.busy))
      case "ask" :: question if question.nonEmpty => Ask.run(api, question.mkString(" "), json)
      case "alerts" :: rest => AlertsCli.run(api, rest, o, json, flags, readFile)
      case ("circuits" | "circuit") :: _ => CircuitsCli.run(api, words, o, json, flags, readFile)
      case ("replay" | "replays" | "calls") :: _ =>
        ReplayCli.run(api, words, o, json, flags, readFile, resolve(api, _))
      case "schema" :: rest => SchemaCli.run(api, rest, o, json, flags, readFile)
      case ("errors" | "error" | "webhook-secrets" | "webhook-secret") :: _ =>
        ErrorsCli.run(api, words, o, json)
      case "queues" :: Nil =>
        raw(api.get("/queues"))(t => api.as[List[QueueInfo]](t).map(View.queues))
      case "workers" :: Nil =>
        raw(api.get("/workers"))(t => api.as[List[ExternalWorker]](t).map(View.pullWorkers))
      case "jobs" :: Nil =>
        for
          prio  <- priorityOf(o)
          flags  = List("queue" -> "queue", "status" -> "status", "limit" -> "limit",
                     "batch" -> "batch", "offset" -> "offset", "search" -> "q")
          query  = flags.flatMap((flag, param) => o.get(flag).map(v => s"$param=${enc(v)}")) ++
                     prio.map(p => s"priority=$p")
          out   <- raw(api.get("/jobs" + query.mkString("?", "&", "").stripSuffix("?")))(t =>
                     api.as[List[Job]](t).map(View.jobs))
        yield out
      case "job" :: id :: Nil =>
        resolve(api, id).flatMap(full => raw(api.get(s"/jobs/$full"))(t => api.as[JobDetails](t).map(View.job)))
      case "stop" :: id :: Nil      => action(api, id, "stop", json)
      case "interrupt" :: id :: Nil => action(api, id, "interrupt", json)
      case "kill" :: id :: Nil      => action(api, id, "kill", json)
      case "retry" :: Nil =>
        for
          statuses <- ZIO.foreach(o.get("status").toList.flatMap(_.split(',').map(_.trim).filter(_.nonEmpty)))(s =>
                        ZIO.fromOption(JobStatus.values.find(_.toString.equalsIgnoreCase(s)))
                          .orElseFail(CliError(s"--status '$s' is not a job status", 2)))
          req       = RetryJobs(o.get("queue"), o.get("handler"), o.get("code"), o.get("batch"), statuses,
                        dryRun = !flags.contains("yes"))
          out      <- raw(api.post("/jobs/retry", req.toJson))(t => api.as[RetryResult](t).map(View.retried))
        yield out
      case "retry" :: id :: Nil => action(api, id, "retry", json)
      case "batches" :: Nil =>
        raw(api.get("/batches"))(t => api.as[List[BatchInfo]](t).map(View.batches))
      case "top" :: Nil =>
        for
          by    <- o.get("by").map(_.toLowerCase) match
                     case None | Some("cpu" | "memory" | "allocated") => ZIO.succeed(o.get("by").map(_.toLowerCase))
                     case Some(other) => ZIO.fail(CliError(s"--by is cpu, memory or allocated, not '$other'", 2))
          limit <- number(o, "limit")
          _     <- ZIO.when(limit.exists(_ < 1))(ZIO.fail(CliError("--limit must be at least 1", 2)))
          query  = List("limit" -> limit.map(_.toString), "queue" -> o.get("queue").map(enc),
                     "running" -> Option.when(flags.contains("running"))("true"))
                     .collect { case (k, Some(v)) => s"$k=$v" }
          out   <- raw(api.get("/usage" + query.mkString("?", "&", "").stripSuffix("?")))(t =>
                     api.as[TopUsage](t).map(View.top(_, by, flags.contains("running"))))
        yield out
      case "batch" :: "retry" :: id :: Nil =>
        raw(api.post(s"/batches/${enc(id)}/retry"))(t => api.as[RetryResult](t).map(View.retried))
      case "batch" :: id :: Nil =>
        raw(api.get(s"/batches/${enc(id)}"))(t => api.as[BatchInfo](t).map(View.batch))
      case "delete" :: id :: Nil =>
        resolve(api, id).flatMap(full => raw(api.delete(s"/jobs/$full"))(t => api.as[Ack](t).map(_.message)))
      case "reschedule" :: id :: Nil =>
        for
          full <- resolve(api, id)
          req  <- timing(o).map(t => RescheduleRequest(t.delaySeconds, None, t.runAtLocal, t.everySeconds, t.cron, t.timeZone))
          _    <- ZIO.when(List(req.delaySeconds, req.runAtLocal, req.everySeconds, req.cron).forall(_.isEmpty))(
                    ZIO.fail(CliError("give the new time: --delay, --at, --every or --cron", 2)))
          out  <- raw(api.post(s"/jobs/$full/reschedule", req.toJson))(t => api.as[Job](t).map(View.rescheduled))
        yield out
      case "run-now" :: id :: Nil =>
        resolve(api, id).flatMap(full =>
          raw(api.post(s"/jobs/$full/run-now", ""))(t =>
            api.as[Job](t).map(j => s"job ${j.id} runs now\nfollow it with: z-strawberries watch ${j.id.take(8)}")))
      case "enqueue" :: queue :: handler :: pairs =>
        for
          body <- enqueueRequest(queue, handler, pairs, o)
          out  <- raw(api.post("/jobs", body.toJson))(t => api.as[Job](t).map(View.enqueued))
        yield out
      case "scheduled" :: Nil =>
        raw(api.get("/jobs?status=Scheduled&limit=100000"))(t => api.as[List[Job]](t).map(View.scheduled))
      case "topics" :: Nil =>
        raw(api.get("/topics"))(t => api.as[List[TopicInfo]](t).map(View.topics))
      case "topic" :: "create" :: name :: Nil =>
        val req = TopicRequest(name, o.getOrElse("description", ""))
        raw(api.post("/topics", req.toJson))(t => api.as[TopicInfo](t).map(i => s"topic ${i.name} created; add subscribers with: z-strawberries subscribe ${i.name} NAME QUEUE HANDLER"))
      case "topic" :: "describe" :: name :: text =>
        raw(api.put(topicPath(name), TopicUpdate(text.mkString(" ")).toJson))(t => api.as[TopicInfo](t).map(View.topic))
      case "topic" :: "delete" :: name :: Nil =>
        raw(api.delete(topicPath(name)))(t => api.as[Ack](t).map(_.message))
      case "topic" :: name :: Nil =>
        raw(api.get(topicPath(name)))(t => api.as[TopicDetails](t).map(View.topicDetails))
      case "subscribe" :: topic :: name :: queue :: handler :: pairs =>
        payload(pairs).flatMap { extra =>
          raw(api.post(s"${topicPath(topic)}/subscribers", SubscriberInfo(name, queue, handler, extra).toJson))(t =>
            api.as[TopicInfo](t).map(View.topic))
        }
      case "resubscribe" :: topic :: name :: queue :: handler :: pairs =>
        payload(pairs).flatMap { extra =>
          raw(api.put(s"${topicPath(topic)}/subscribers/${enc(name)}", SubscriberInfo(name, queue, handler, extra).toJson))(t =>
            api.as[TopicInfo](t).map(View.topic))
        }
      case "unsubscribe" :: topic :: name :: Nil =>
        raw(api.delete(s"${topicPath(topic)}/subscribers/${enc(name)}"))(t => api.as[TopicInfo](t).map(View.topic))
      case "publish" :: topic :: pairs =>
        payload(pairs).flatMap { p =>
          raw(api.post(s"/topics/$topic/publish", PublishRequest(p).toJson))(t =>
            api.as[PublishResponse](t).map(View.published))
        }
      case "scripts" :: Nil =>
        raw(api.get("/scripts"))(t => api.as[ScriptsInfo](t).map(View.scripts))
      case "script" :: "create" :: name :: Nil =>
        for
          file <- ZIO.fromOption(o.get("file")).orElseFail(CliError("give the code with --file FILE", 2))
          code <- readFile(file)
          lang <- language(o.get("lang"), Some(file))
          time <- number(o, "timeout")
          mem  <- number(o, "memory-mb")
          req   = NewScriptWorker(name, lang, code, o.getOrElse("description", ""), time.getOrElse(300L),
                    mem.map(_.toInt))
          out  <- raw(api.post("/scripts", req.toJson))(t => api.as[ScriptWorker](t).map(w =>
                    s"script worker ${w.name} created (${w.language})\n" +
                      s"try it:  z-strawberries script test ${w.name} key=value\n" +
                      s"use it:  z-strawberries enqueue QUEUE ${w.name} key=value"))
        yield out
      case "script" :: "update" :: name :: Nil =>
        for
          code <- ZIO.foreach(o.get("file"))(readFile)
          lang <- ZIO.foreach(o.get("lang"))(l => language(Some(l), None))
          time <- number(o, "timeout")
          mem  <- number(o, "memory-mb")
          req   = ScriptWorkerChange(lang, code, o.get("description"), time, mem.map(_.toInt))
          _    <- ZIO.when(req == ScriptWorkerChange())(
                    ZIO.fail(CliError("give --file, --lang, --description, --timeout or --memory-mb", 2)))
          out  <- raw(api.put(s"/scripts/${enc(name)}", req.toJson))(t => api.as[ScriptWorker](t).map(w =>
                    s"script worker ${w.name} changed; jobs that start from now on run the new code"))
        yield out
      case "script" :: "delete" :: name :: Nil =>
        if !flags.contains("yes") then ZIO.fail(CliError(s"this removes script worker $name; add --yes to go on", 2))
        else raw(api.delete(s"/scripts/${enc(name)}"))(t => api.as[Ack](t).map(_.message))
      case "script" :: "test" :: name :: pairs =>
        for
          p    <- payload(pairs)
          code <- ZIO.foreach(o.get("file"))(readFile)
          lang <- ZIO.foreach(code)(_ => language(o.get("lang"), o.get("file")))
          out  <- raw(api.post(s"/scripts/${enc(name)}/test", ScriptTest(p, code, lang).toJson))(t =>
                    api.as[ScriptTestResult](t).map(View.scriptTest))
        yield out
      case "script" :: name :: Nil =>
        raw(api.get(s"/scripts/${enc(name)}"))(t => api.as[ScriptWorker](t).map(View.script))
      case "import" :: file :: Nil =>
        for
          queue   <- ZIO.fromOption(o.get("queue")).orElseFail(CliError("give the queue with --queue Q", 2))
          handler <- ZIO.fromOption(o.get("handler")).orElseFail(CliError("give the handler with --handler H", 2))
          text    <- readFile(file)
          rows    <- ZIO.fromEither(PayloadFile.parse(file, text)).mapError(e => CliError(s"$file: $e", 2))
          view     = View.overview(PayloadFile.overview(PayloadFile.format(file, text), rows))
          delay   <- number(o, "delay")
          spread  <- number(o, "spread")
          at      <- ZIO.foreach(o.get("at"))(text =>
                       ZIO.attempt(LocalDateTime.parse(text.trim.replace(' ', 'T'))
                         .atZone(o.get("tz").map(ZoneId.of).getOrElse(ZoneId.systemDefault())).toInstant.toEpochMilli)
                         .orElseFail(CliError(s"--at '$text' should look like 2026-12-31 09:30", 2)))
          _       <- ZIO.foreachDiscard(o.get("key-field"))(f =>
                       ZIO.when(!rows.exists(_.contains(f)))(ZIO.fail(CliError(s"$file has no column '$f'", 2))))
          done    <- ZIO.foreach(o.get("on-complete"))(t => t.split('/') match
                       case Array(q, h) if q.nonEmpty && h.nonEmpty => ZIO.succeed(BatchCallback(q, h))
                       case _ => ZIO.fail(CliError(s"--on-complete '$t' should look like QUEUE/HANDLER", 2)))
          req      = BulkEnqueue(queue, handler, rows, o.get("key-field"), at, delay, spread, o.get("once"),
                       batchName = Some(o.getOrElse("name", java.nio.file.Paths.get(file).getFileName.toString)),
                       onComplete = done)
          plan     = View.importPlan(req)
          out     <- if !flags.contains("yes") then ZIO.succeed(s"$view\n\n$plan\nAdd --yes to enqueue them.")
                     else raw(api.post("/jobs/bulk", req.toJson))(t =>
                       api.as[BulkResult](t).map(r => s"$view\n\n${View.bulkResult(r, queue)}"))
        yield out
      case "tail" :: file :: Nil =>
        Tail.settings(file, o, flags).flatMap(s =>
          Tail.run(api, s, line => Console.printLine(line).orDie))
      case "migrate" :: "layouts" :: Nil =>
        raw(api.get("/migrate/layouts"))(t => api.as[List[RedisLayout]](t).map(View.layouts))
      case "migrate" :: "layout" :: name :: Nil =>
        api.get("/migrate/layouts").flatMap(api.as[List[RedisLayout]]).flatMap(all =>
          ZIO.fromOption(all.find(_.name == name)).orElseFail(CliError(
            s"no layout named $name; there are ${all.map(_.name).mkString(", ")}", 2)).map(_.toJsonPretty))
      case "migrate" :: url :: Nil =>
        for
          from   <- ZIO.fromOption(o.get("from")).orElseFail(CliError(
                      "give the job system with --from sidekiq, bull, resque or a layout file (.json)", 2))
          layout <- layoutOf(api, from)
          queues <- pairsOf(o.get("queues"), "--queues")
          names  <- pairsOf(o.get("handlers"), "--handlers")
          states <- ZIO.foreach(o.get("states").toList.flatMap(_.split(",").map(_.trim).filter(_.nonEmpty)))(s =>
                      ZIO.fromOption(SourceState.values.find(_.toString.equalsIgnoreCase(s)))
                        .orElseFail(CliError(s"--states takes waiting, scheduled, retry, active; not '$s'", 2)))
          scan   <- api.post("/migrate/scan", MigrationConnect(url, layout).toJson).flatMap(api.as[MigrationScan])
          req     = MigrationRequest(url, layout, queues, names,
                      if states.isEmpty then MigrationRequest(url, layout).states else states, dryRun = !flags("yes"))
          result <- api.post("/migrate", req.toJson).flatMap(api.as[MigrationResult])
        yield
          if json then result.toJson
          else View.migration(scan, req, result) + (if req.dryRun then "\nAdd --yes to copy them." else "")
      case "backup" :: Nil =>
        val query = o.get("queue").fold("")(q => s"?queue=${enc(q)}")
        for
          text <- api.get(s"/backup$query")
          b    <- api.as[Backup](text)
          out   = o.getOrElse("out", View.backupFile(b))
          _    <- ZIO.attemptBlocking(java.nio.file.Files.writeString(java.nio.file.Path.of(out), text))
                    .mapError(e => CliError(s"could not write $out: ${e.getMessage}"))
        yield if json then text else s"${View.backupSummary(b)}\nsaved to $out (${text.length / 1024} KB)"
      case "restore" :: file :: Nil =>
        for
          text <- ZIO.attemptBlocking(java.nio.file.Files.readString(java.nio.file.Path.of(file)))
                    .mapError(e => CliError(s"could not read $file: ${e.getMessage}", 2))
          b    <- ZIO.fromEither(text.fromJson[Backup]).mapError(e => CliError(s"$file is not a backup: $e", 2))
          scope = o.get("queue").orElse(b.queue).fold("the whole server")(q => s"queue $q")
          _    <- ZIO.unless(flags("yes"))(ZIO.fail(CliError(
                    s"${View.backupSummary(b)}\nrestoring makes $scope exactly as in this backup: the jobs there " +
                      "now are removed and running ones interrupted. Add --yes to restore.", 2)))
          query = o.get("queue").fold("")(q => s"?queue=${enc(q)}")
          out  <- raw(api.post(s"/restore$query", text))(t => api.as[RestoreResult](t).map(_.message))
        yield out
      case "backups" :: rest => BackupCli.command(api, rest, o, json, flags)
      case "handlers" :: Nil =>
        raw(api.get("/handlers"))(t => api.as[List[String]](t).map(_.mkString("\n")))
      case "system" :: Nil =>
        raw(api.get("/system"))(s => api.as[SystemInfo](s).flatMap(info =>
          api.get("/queues").flatMap(q => api.as[List[QueueInfo]](q)).map(View.system(info, _))))
      case "quiet" :: "status" :: Nil =>
        raw(api.get("/quiet"))(t => api.as[QuietState](t).map(View.quiet))
      case "quiet" :: Nil =>
        def state = api.get("/quiet").flatMap(api.as[QuietState])
        for
          limit <- number(o, "timeout").map(_.getOrElse(300L))
          _     <- ZIO.when(limit < 1)(ZIO.fail(CliError("--timeout must be at least 1", 2)))
          first <- api.post("/quiet").flatMap(api.as[QuietState])
          last  <- if !flags.contains("wait") then ZIO.succeed(first)
                   else
                     state.repeat(Schedule.spaced(500.millis) && Schedule.recurUntil[QuietState](_.running <= 0))
                       .map(_._2)
                       .timeoutFail(CliError(s"quiet, but jobs are still running after $limit s", 1))(
                         Duration.fromSeconds(limit))
                       .flatMap(s => if s.running > 0 then state else ZIO.succeed(s))
          out    = if json then last.toJson else View.quiet(last)
        yield out
      case "resume" :: Nil =>
        raw(api.post("/resume"))(t => api.as[QuietState](t).map(View.quiet))
      case "node" :: rest if rest.size <= 1 && !rest.headOption.exists(Set("drain", "undrain")) =>
        nodeId(api, rest.headOption).flatMap(id => raw(api.get(s"/cluster/nodes/${enc(id)}"))(t =>
          api.as[ClusterRoutes.DrainState](t).map(View.drain)))
      case "node" :: "undrain" :: rest if rest.size <= 1 =>
        nodeId(api, rest.headOption).flatMap(id => raw(api.post(s"/cluster/nodes/${enc(id)}/undrain"))(t =>
          api.as[ClusterRoutes.DrainState](t).map(View.drain)))
      case "node" :: "drain" :: rest if rest.size <= 1 =>
        for
          id    <- nodeId(api, rest.headOption)
          limit <- number(o, "timeout").map(_.getOrElse(300L))
          _     <- ZIO.when(limit < 1)(ZIO.fail(CliError("--timeout must be at least 1", 2)))
          path   = s"/cluster/nodes/${enc(id)}"
          state  = api.get(path).flatMap(api.as[ClusterRoutes.DrainState])
          first <- api.post(s"$path/drain").flatMap(api.as[ClusterRoutes.DrainState])
          last  <- if !flags.contains("wait") then ZIO.succeed(first)
                   else
                     state.repeat(Schedule.spaced(500.millis) && Schedule.recurUntil[ClusterRoutes.DrainState](_.leading.isEmpty))
                       .map(_._2)
                       .timeoutFail(CliError(s"node $id still leads projects after $limit s", 1))(Duration.fromSeconds(limit))
        yield if json then last.toJson else View.drain(last)
      case "cluster" :: Nil =>
        api.get("/cluster").map(t => if json then t else View.cluster(t)).catchSome {
          case CliError(m, _) if m.startsWith("404") => ZIO.succeed("single-node mode (no cluster)")
        }
      case "watch" :: rest if rest.size <= 1 =>
        for
          id   <- ZIO.foreach(rest.headOption)(resolve(api, _))
          path  = id.fold("/events")(i => s"/events?job=$i")
          _    <- Console.printLine(s"watching ${id.getOrElse("all jobs")} (Ctrl+C to stop)").orDie
          _    <- api.stream(path) { data =>
                    val line = if json then data else data.fromJson[TimelineEvent].fold(_ => data, View.event)
                    Console.printLine(line).orDie
                  }
        yield ""
      case (w @ ("whoami" | "keys" | "key" | "users" | "user" | "audit" | "access")) :: rest =>
        SecurityCli.run(api, w :: rest, o, json, flags)
      case other =>
        // A known command with the wrong arguments gets its own usage, not the whole help.
        usageOf(other.head) match
          case Some(lines) => ZIO.fail(CliError(s"${other.head}: missing or extra arguments; usage:\n$lines", code = 2))
          case None        => ZIO.fail(CliError(s"unknown command: ${other.mkString(" ")}\n\n$usage", code = 2))

  // The node to drain: the one given, or else the node this command talks to.
  private def nodeId(api: CliApi, named: Option[String]): IO[CliError, String] =
    named match
      case Some(id) => ZIO.succeed(id)
      case None =>
        api.get("/cluster").catchSome {
          case CliError(m, _) if m.startsWith("404") => ZIO.fail(CliError("single-node mode: there is no node to drain", 2))
        }.flatMap(t => ZIO.fromEither(t.fromJson[Json.Obj]).mapError(e => CliError(e, 1)))
          .flatMap(o => ZIO.fromOption(o.get("node").flatMap(_.asString)).orElseFail(CliError("no node id in /cluster", 1)))

  /** The usage lines of one command ("enqueue", "topic"...), from the help text. */
  def usageOf(command: String): Option[String] =
    val lines = usage.linesIterator.toVector
    val found = lines.indices.filter(i => lines(i).startsWith(s"  $command ") || lines(i) == s"  $command")
    Option.when(found.nonEmpty)(found.flatMap { i =>
      lines(i) +: lines.drop(i + 1).takeWhile(l => l.startsWith("        ") && l.trim.nonEmpty)
    }.mkString("\n"))

  private def enc(text: String): String = java.net.URLEncoder.encode(text, "UTF-8").replace("+", "%20")
  private def topicPath(name: String): String = s"/topics/${enc(name)}"

  // Stop or interrupt, then show the job with its side effects (what was undone or kept).
  private def action(api: CliApi, id: String, verb: String, json: Boolean) =
    for
      full    <- resolve(api, id)
      job     <- api.post(s"/jobs/$full/$verb")
      details <- api.get(s"/jobs/$full")
      out     <- if json then ZIO.succeed(job) else api.as[JobDetails](details).map(View.job)
    yield out

  /** A full job id, from the id itself or its first characters. */
  private def resolve(api: CliApi, id: String): IO[CliError, String] =
    if id.length >= 36 then ZIO.succeed(id)
    else
      api.get("/jobs?limit=100000").flatMap(api.as[List[Job]]).flatMap { jobs =>
        jobs.map(_.id).filter(_.startsWith(id)) match
          case List(one) => ZIO.succeed(one)
          case Nil       => ZIO.fail(CliError(s"404: no job id starts with '$id'"))
          case many      => ZIO.fail(CliError(s"'$id' matches ${many.size} jobs; type more characters"))
      }

  private def enqueueRequest(queue: String, handler: String, pairs: List[String], o: Map[String, String]) =
    for
      p       <- payload(pairs)
      t       <- timing(o)
      r       <- ZIO.fromEither(o.get("retry").fold(Right(Nil))(retryRules))
                   .mapError(CliError(_, 2))
      prio    <- priorityOf(o)
      unique  <- ZIO.fromEither(uniqueOf(o))
      runtime <- number(o, "max-runtime")
      stuck   <- number(o, "stuck-after")
    yield EnqueueRequest(queue, handler, p, o.get("key"), t.delaySeconds, None, t.everySeconds,
      t.cron, t.runAtLocal, t.timeZone, r, o.get("idempotency-key"), prio, o.get("unique"), unique,
      runtime, stuck)

  // --priority: 0 to 9, or low, normal, high, critical.
  private def priorityOf(o: Map[String, String]): IO[CliError, Option[Int]] =
    ZIO.foreach(o.get("priority"))(v => ZIO.fromEither(Priority.parse(v)).mapError(CliError(_, 2)))

  // --unique-fields, --unique-scope, --unique-window and --on-conflict as UniqueOptions;
  // None when none of them is given (a bare --unique KEY then holds it while active).
  private def uniqueOf(o: Map[String, String]): Either[CliError, Option[UniqueOptions]] =
    val asked =
      List("unique-fields", "unique-scope", "unique-window", "on-conflict").exists(o.contains)
    if !asked then Right(None)
    else
      for
        scope  <- o.get("unique-scope").fold(Right(UniqueScope.Active))(v =>
                    UniqueScope.values.find(_.toString.equalsIgnoreCase(v.trim))
                      .toRight(CliError(s"--unique-scope is queued, active or window, not '$v'",
                        2)))
        window <- o.get("unique-window").fold(Right(None))(v =>
                    v.toLongOption.map(Some(_))
                      .toRight(CliError("--unique-window needs a number of seconds", 2)))
        policy <- o.get("on-conflict").fold(Right(OnConflict.Reject))(v => v.trim.toLowerCase match
                    case "reject"                    => Right(OnConflict.Reject)
                    case "existing" | "returnexisting" => Right(OnConflict.ReturnExisting)
                    case _ => Left(CliError(s"--on-conflict is reject or existing, not '$v'", 2)))
        fields  = o.get("unique-fields").toList.flatMap(_.split(',').map(_.trim).filter(_.nonEmpty))
        _      <- Either.cond(fields.nonEmpty || o.contains("unique"), (),
                    CliError("give --unique KEY or --unique-fields F,... with the other " +
                      "--unique options", 2))
      yield Some(UniqueOptions(fields, scope, window, policy))

  // "user_not_found=fix:default/create_customer:3;card_declined=fail;*=retry:5"
  private def retryRules(text: String): Either[String, List[RetryRule]] =
    text.split(';').toList.map(_.trim).filter(_.nonEmpty).foldLeft[Either[String, List[RetryRule]]](Right(Nil)) {
      (acc, part) =>
        acc.flatMap { done =>
          part.split("=", 2) match
            case Array(code, spec) if code.trim.nonEmpty =>
              val bits     = spec.trim.split(':').toList
              val attempts = bits.drop(1).flatMap(_.toIntOption).headOption
              val followUp = bits.drop(1).find(_.contains('/')).map(_.split("/", 2)).collect {
                case Array(q, h) => FollowUp(q, h)
              }
              val action = bits.headOption.map(_.toLowerCase) match
                case Some("retry") => Right(OnError.Retry)
                case Some("fail")  => Right(OnError.Fail)
                case Some("fix")   => Right(OnError.FixThenRetry)
                case other         => Left(s"--retry: '${other.getOrElse("")}' should be retry, fail or fix")
              action.map(a => done :+ RetryRule(code.trim, a, attempts, followUp = followUp))
            case _ => Left(s"--retry: '$part' should look like CODE=retry:3")
        }
    }

  // --delay / --at / --every / --cron with --tz. --at is a wall-clock time, sent with its
  // zone (--tz, or this computer's zone); the server turns it into an instant.
  private def timing(o: Map[String, String]): IO[CliError, RescheduleRequest] =
    for
      delay <- number(o, "delay")
      every <- number(o, "every")
      at    <- ZIO.foreach(o.get("at"))(text =>
                 ZIO.attempt(LocalDateTime.parse(text.trim.replace(' ', 'T')))
                   .mapBoth(_ => CliError(s"--at '$text' should look like 2026-12-31 09:30", 2), _.toString))
      zone   = o.get("tz").orElse(at.map(_ => ZoneId.systemDefault().getId))
    yield RescheduleRequest(delay, None, at, every, o.get("cron"), zone)

  private def number(o: Map[String, String], name: String): IO[CliError, Option[Long]] =
    ZIO.foreach(o.get(name))(v => ZIO.fromOption(v.toLongOption).orElseFail(CliError(s"--$name needs a number", 2)))

  /** A layout that comes with the server, by name, or one in a .json file. */
  private def layoutOf(api: CliApi, from: String): IO[CliError, RedisLayout] =
    if from.endsWith(".json") then
      readFile(from).flatMap(t => ZIO.fromEither(t.fromJson[RedisLayout]).mapError(e => CliError(s"$from is not a layout: $e", 2)))
    else
      api.get("/migrate/layouts").flatMap(api.as[List[RedisLayout]]).flatMap(all =>
        ZIO.fromOption(all.find(_.name == from)).orElseFail(CliError(
          s"no layout named $from; there are ${all.map(_.name).mkString(", ")}, or give a .json file", 2)))

  /** "old=new,old2=new2" as a map. */
  private def pairsOf(text: Option[String], flag: String): IO[CliError, Map[String, String]] =
    ZIO.foreach(text.toList.flatMap(_.split(",").map(_.trim).filter(_.nonEmpty)))(p =>
      p.split("=", 2) match
        case Array(a, b) if a.trim.nonEmpty && b.trim.nonEmpty => ZIO.succeed(a.trim -> b.trim)
        case _ => ZIO.fail(CliError(s"$flag takes old=new pairs separated by commas, not '$p'", 2))
    ).map(_.toMap)

  private def readFile(file: String): IO[CliError, String] =
    ZIO.attemptBlocking(java.nio.file.Files.readString(java.nio.file.Path.of(file)))
      .mapError(e => CliError(s"could not read $file: ${e.getMessage}", 2))

  /** --lang, or else the file's extension. */
  private def language(flag: Option[String], file: Option[String]): IO[CliError, ScriptLanguage] =
    val word = flag.map(_.toLowerCase).orElse(file.map(_.toLowerCase).collect {
      case f if f.endsWith(".js") || f.endsWith(".mjs") => "javascript"
      case f if f.endsWith(".py")                       => "python"
      case f if f.endsWith(".rb")                       => "ruby"
    })
    word match
      case Some("javascript" | "js" | "node") => ZIO.succeed(ScriptLanguage.JavaScript)
      case Some("python" | "py")              => ZIO.succeed(ScriptLanguage.Python)
      case Some("ruby" | "rb")                => ZIO.succeed(ScriptLanguage.Ruby)
      case Some(other)                        => ZIO.fail(CliError(s"--lang '$other': use javascript, python or ruby", 2))
      case None                               => ZIO.fail(CliError("give the language with --lang javascript|python|ruby", 2))

  private def payload(pairs: List[String]): IO[CliError, Map[String, String]] =
    ZIO.foreach(pairs) { pair =>
      pair.split("=", 2) match
        case Array(k, v) if k.nonEmpty => ZIO.succeed(k -> v)
        case _                         => ZIO.fail(CliError(s"'$pair' should look like key=value", 2))
    }.map(_.toMap)

  // --name value options, --json style flags, and the remaining words.
  private val flagNames = Set("json", "yes", "running", "wait", "all", "no-check", "remove",
    "allow-live", "fresh", "enforce", "from-start")
  private def number(o: Map[String, String], key: String, default: Long): Either[CliError, Long] =
    o.get(key).fold(Right(default))(v => v.toLongOption.toRight(CliError(s"--$key must be a number, not '$v'", 2)))

  /** A queue from `queue add` options, or `base` with the options given (`queue update`). An
    * optional limit given as "none" is removed. */
  private def queueOf(name: String, o: Map[String, String], base: QueueConfig = QueueConfig(""))
      : Either[CliError, QueueConfig] =
    def opt[A](key: String, old: Option[A])(read: String => Option[A])
        : Either[CliError, Option[A]] =
      o.get(key) match
        case None                                  => Right(old)
        case Some(v) if v.equalsIgnoreCase("none") => Right(None)
        case Some(v) =>
          read(v.trim).map(Some(_)).toRight(CliError(s"--$key must be a number, not '$v'", 2))
    for
      lanes    <- number(o, "partitions", base.partitions)
      attempts <- number(o, "attempts", base.maxAttempts)
      backoff  <- number(o, "backoff", base.backoffMillis)
      timeout  <- number(o, "timeout", base.timeoutSeconds)
      capacity <- opt("capacity", base.capacity)(_.toIntOption)
      rate     <- o.get("rate") match
                    case None => Right(base.rateLimit)
                    case Some(v) if v.equalsIgnoreCase("none") => Right(None)
                    case Some(v) => v.split('/').map(_.trim) match
                      case Array(j, s) if j.toIntOption.isDefined && s.toLongOption.isDefined =>
                        Right(Some(RateLimit(j.toInt, s.toLong)))
                      case _ => Left(CliError(s"--rate '$v' should look like JOBS/SECONDS, " +
                        "for example 100/60", 2))
      payload  <- opt("max-payload-kb", base.maxPayloadKb)(_.toIntOption)
      memory   <- opt("memory-mb", base.memoryMb)(_.toIntOption)
      runtime  <- opt("max-runtime", base.maxRuntimeSeconds)(_.toLongOption)
      stuck    <- opt("stuck-after", base.stuckAfterSeconds)(_.toLongOption)
      killAt   <- number(o, "kill-after", base.killAfterSeconds)
      aging    <- number(o, "aging", base.agingSeconds)
      external <- o.get("external").fold(Right(base.external))(v =>
                    v.trim.toLowerCase match
                      case "true" | "yes" | "on"  => Right(true)
                      case "false" | "no" | "off" => Right(false)
                      case _ => Left(CliError(s"--external is true or false, not '$v'", 2)))
      strategy <- o.get("strategy").fold(Right(base.strategy))(s =>
                    FullStrategy.values.find(_.toString.equalsIgnoreCase(s))
                      .toRight(CliError(s"--strategy is BackPressure, Dropping or Sliding, not '$s'", 2)))
    yield base.copy(name = name, capacity = capacity, strategy = strategy, partitions = lanes.toInt,
      maxAttempts = attempts.toInt, backoffMillis = backoff, timeoutSeconds = timeout,
      keyField = o.get("key-field")
        .fold(base.keyField)(k => Option.when(!k.equalsIgnoreCase("none"))(k)),
      rateLimit = rate, maxPayloadKb = payload, memoryMb = memory, maxRuntimeSeconds = runtime,
      stuckAfterSeconds = stuck, killAfterSeconds = killAt, agingSeconds = aging,
      hosts = o.get("hosts").fold(base.hosts)(h =>
        if h.equalsIgnoreCase("none") then Nil
        else h.split(',').map(_.trim.toLowerCase).filter(_.nonEmpty).toList.distinct),
      external = external)

  /** "emails:4:3,billing:2" as queues: NAME[:LANES[:ATTEMPTS[:TIMEOUT_SEC]]]. */
  private def queueSpecs(text: String): Either[CliError, List[QueueConfig]] =
    val specs = text.split(',').map(_.trim).filter(_.nonEmpty).toList
    specs.foldLeft[Either[CliError, List[QueueConfig]]](Right(Nil)) { (done, spec) =>
      done.flatMap { list =>
        val parts = spec.split(':').toList
        val nums  = parts.drop(1).map(_.toLongOption)
        if parts.size > 4 || nums.contains(None) then
          Left(CliError(s"queue '$spec': write NAME[:LANES[:ATTEMPTS[:TIMEOUT_SEC]]]", 2))
        else
          val n = nums.flatten
          Right(list :+ QueueConfig(parts.head, None, FullStrategy.BackPressure, n.lift(0).getOrElse(1L).toInt,
            n.lift(1).getOrElse(3L).toInt, 1000, n.lift(2).getOrElse(300L)))
      }
    }

  private def parse(args: List[String]): (Map[String, String], Set[String], List[String]) =
    @annotation.tailrec
    def loop(rest: List[String], o: Map[String, String], f: Set[String], w: List[String])
        : (Map[String, String], Set[String], List[String]) =
      rest match
        case flag :: tail if flag.startsWith("--") && flagNames(flag.drop(2)) =>
          loop(tail, o, f + flag.drop(2), w)
        case name :: value :: tail if name.startsWith("--") => loop(tail, o + (name.drop(2) -> value), f, w)
        case word :: tail                                    => loop(tail, o, f, w :+ word)
        case Nil                                             => (o, f, w)
    loop(args, Map.empty, Set.empty, Nil)
