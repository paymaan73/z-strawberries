// Copies jobs in from any job system that keeps them in Redis. A RedisLayout says where it
// keeps them (keys, their Redis type, the job's state there) and where a job's handler,
// payload, id and run time are. Sidekiq, Bull/BullMQ and Resque come as layouts; any other
// is written the same way.
//
// The old system is only read: every Redis call goes through ReadOnly, which has read
// commands only. Every copied job gets the idempotency key "<layout>:<queue>:<id>", so
// copying again adds only the jobs that are new since the last time.
package zstrawberries.engine

import zstrawberries.model.Words.{count, verb}
import java.net.URI
import java.security.MessageDigest
import java.util.regex.Pattern
import scala.jdk.CollectionConverters.*
import scala.util.matching.Regex
import redis.clients.jedis.{DefaultJedisClientConfig, HostAndPort, Jedis}
import redis.clients.jedis.params.ScanParams
import redis.clients.jedis.resps.ScanResult
import zio.*
import zio.json.*
import zio.json.ast.Json
import zstrawberries.model.*
import zstrawberries.model.ApiError.*
import SourceState.*

object Migration:
  val maxJobs = 100000
  val maxKeys = 10000 // per source
  val kinds   = List("list", "zset", "set", "hash", "string")

  // ---- layouts that come with the server --------------------------------------------------

  val sidekiq = RedisLayout(
    "sidekiq",
    "Sidekiq (Ruby), with ActiveJob too: queues, scheduled jobs, retries and running jobs. " +
      "With a namespace, put it before each key (myapp:queue:{queue}).",
    List(
      JobSource("queue:{queue}", "list", Waiting),
      JobSource("schedule", "zset", Scheduled),
      JobSource("retry", "zset", Retry),
      JobSource("*:work", "hash", Active, inner = Some("payload"))
    ),
    JobFields(
      handler = List("wrapped", "class"),
      payload = List("args.0.arguments", "args"),
      id = List("jid"),
      queue = List("queue"),
      attempts = List("retry_count"),
      runAt = List("@score"),
      runAtInSeconds = true
    )
  )

  val bull = RedisLayout(
    "bull",
    "Bull and BullMQ (Node.js): waiting, paused, prioritized, delayed and active jobs. " +
      "With another prefix than bull, change it in each key.",
    List("wait" -> Waiting, "paused" -> Waiting, "prioritized" -> Waiting, "delayed" -> Scheduled, "active" -> Active)
      .map((list, state) =>
        JobSource(s"bull:{queue}:$list", if list == "prioritized" || list == "delayed" then "zset" else "list", state,
          byId = Some("bull:{queue}:{id}"))),
    JobFields(handler = List("name"), payload = List("data"), attempts = List("attemptsMade"),
      runAt = List("timestamp", "delay"))
  )

  val resque = RedisLayout(
    "resque",
    "Resque (Ruby): the jobs waiting in its queues.",
    List(JobSource("resque:queue:{queue}", "list", Waiting)),
    JobFields(handler = List("class"), payload = List("args"), id = Nil)
  )

  val layouts = List(sidekiq, bull, resque)

  /** What is wrong with a layout, if anything. */
  def check(l: RedisLayout): Either[String, Unit] =
    def paths(name: String, ps: List[String]) =
      ps.find(p => p.trim.isEmpty || p.split("\\.", -1).exists(_.isEmpty)).map(p => s"$name has an empty path in '$p'")
    val problems =
      Option.when(!l.name.matches("[a-z0-9][a-z0-9_-]{0,39}"))(
        "the name takes lower-case letters, digits, - and _ (it goes into each job's idempotency key)").toList ++
        Option.when(l.sources.isEmpty)("give at least one source: a key where jobs are kept") ++
        l.sources.flatMap { s =>
          Option.when(s.key.trim.isEmpty)("a source has no key") ++
            Option.when(!kinds.contains(s.kind))(s"source ${s.key}: kind is one of ${kinds.mkString(", ")}, not '${s.kind}'") ++
            Option.when(s.key.split("\\{queue\\}", -1).length > 2)(s"source ${s.key}: {queue} only once") ++
            s.byId.filterNot(_.contains("{id}")).map(k => s"source ${s.key}: byId '$k' needs {id} where the id goes") ++
            Option.when(!s.key.contains("{queue}") && l.fields.queue.isEmpty)(
              s"source ${s.key}: its jobs have no queue; put {queue} in the key or give a queue field") ++
            s.inner.filter(_.trim.isEmpty).map(_ => s"source ${s.key}: inner is empty")
        } ++
        Option.when(l.fields.handler.isEmpty)("give where the handler is (fields.handler), e.g. class or name") ++
        Option.when(l.fields.payload.isEmpty)("give where the payload is (fields.payload), e.g. args or data") ++
        paths("handler", l.fields.handler) ++ paths("payload", l.fields.payload) ++ paths("id", l.fields.id) ++
        paths("queue", l.fields.queue) ++ paths("attempts", l.fields.attempts) ++ paths("runAt", l.fields.runAt)
    problems.headOption.toLeft(())

  // ---- scan and copy ----------------------------------------------------------------------

  /** Reads the old system and says what copying would do. Nothing is changed anywhere. */
  def scan(engine: Engine, req: MigrationConnect): IO[ApiError, MigrationScan] =
    for
      read <- readAll(req.redisUrl, req.layout)
      (server, jobs, found) = read
      queues = jobs.groupBy(_.queue).toList.sortBy(_._1).map { (name, list) =>
                 SourceQueue(name, list.groupBy(_.state.toString).view.mapValues(_.size).toMap,
                   Option.when(engine.queues.config(name).isDefined)(name))
               }
      handlers = jobs.groupBy(_.handler).toList.sortBy((n, l) => (-l.size, n)).map { (name, list) =>
                   SourceHandler(name, list.size, matching(engine, name))
                 }
      busy       = jobs.count(_.state == Active)
      unreadable = found.map(_.unreadable).sum
      notes = Option.when(busy > 0)(s"${count(busy, "job")} ${verb(busy, "is", "are")} running in the old system right now; copying runs " +
                  "them again here, so stop its workers first or leave Active out").toList ++
                Option.when(unreadable > 0)(s"${count(unreadable, "item")} ${verb(unreadable, "is not a job", "are not jobs")} of this layout and left out (" +
                  found.flatMap(f => f.problem.map(p => s"${f.key}: $p")).headOption.getOrElse("") + ")").toList ++
                Option.when(jobs.isEmpty && found.forall(_.keys == 0))(
                  "no key matches this layout: check the URL, the database (/0, /1...) and the keys' prefix").toList
    yield MigrationScan(req.layout.name, server, jobs.size, found, queues, handlers, jobs.take(5), notes)

  /** Enqueues the chosen jobs here (or only counts them, in a dry run). */
  def run(engine: Engine, req: MigrationRequest): IO[ApiError, MigrationResult] =
    for
      _     <- ZIO.foreachDiscard(req.queues.values.toSet)(q =>
                 ZIO.when(engine.queues.config(q).isEmpty)(ZIO.fail(NotFound(s"no queue named '$q' in this project"))))
      _     <- ZIO.foreachDiscard(req.handlers.values.toSet)(h =>
                 ZIO.when(engine.handlers.get(h).isEmpty)(ZIO.fail(BadRequest(s"no handler named '$h' in this project"))))
      read  <- readAll(req.redisUrl, req.layout)
      (_, jobs, _) = read
      now   <- Time.now
      plan   = jobs.map(j => j -> why(engine, req, j))
      chosen = plan.collect { case (j, None) => j }
      skips  = plan.collect { case (_, Some(reason)) => reason }.groupBy(identity).view.mapValues(_.size).toMap
      done  <- if req.dryRun then ZIO.succeed(List.empty[Job])
               else ZIO.foreachPar(chosen)(j => engine.jobs.enqueue(request(engine, req, j, now))).withParallelism(64)
      old    = done.count(_.createdAt < now)
      states = chosen.groupBy(_.state.toString).view.mapValues(_.size).toMap
      added  = if req.dryRun then chosen.size else done.size - old
      skip   = plan.size - chosen.size
      _     <- ZIO.unless(req.dryRun)(ZIO.logInfo(s"copied ${count(added, "job")} in with layout ${req.layout.name}"))
    yield MigrationResult(added, old, skip, states, skips, req.dryRun,
      if req.dryRun then s"${count(chosen.size, "job")} would be copied in; $skip skipped"
      else s"${count(added, "job")} copied in" + (if old > 0 then s"; $old ${verb(old, "was", "were")} copied before" else "") +
        (if skip > 0 then s"; $skip skipped" else ""))

  private def why(engine: Engine, req: MigrationRequest, j: SourceJob): Option[String] =
    if !req.states.contains(j.state) then Some(s"${j.state} not chosen")
    else if queueFor(engine, req, j.queue).isEmpty then Some(s"queue ${j.queue} not mapped")
    else if handlerFor(engine, req, j.handler).isEmpty then Some(s"handler ${j.handler} not mapped")
    else None

  private def queueFor(engine: Engine, req: MigrationRequest, name: String): Option[String] =
    req.queues.get(name).filter(_.nonEmpty).orElse(Option.when(engine.queues.config(name).isDefined)(name))

  private def handlerFor(engine: Engine, req: MigrationRequest, name: String): Option[String] =
    req.handlers.get(name).filter(_.nonEmpty).orElse(matching(engine, name))

  private def request(engine: Engine, req: MigrationRequest, j: SourceJob, now: Long): EnqueueRequest =
    EnqueueRequest(
      queue = queueFor(engine, req, j.queue).get,
      handler = handlerFor(engine, req, j.handler).get,
      payload = j.payload,
      runAt = j.runAt.filter(_ > now),
      idempotencyKey = Some(s"${req.layout.name}:${j.queue}:${j.id}")
    )

  /** A handler here with the same name, or the name in snake_case or kebab-case, with or
    * without a Job/Worker ending (Mailers::WelcomeMailerJob -> welcome_mailer). */
  def matching(engine: Engine, name: String): Option[String] =
    val words = name.split("::").last.split('.').last.replaceAll("([a-z0-9])([A-Z])", "$1_$2").toLowerCase
    val bare  = words.stripSuffix("_job").stripSuffix("_worker")
    List(name, words, bare).flatMap(w => List(w, w.replace('_', '-'))).distinct.find(engine.handlers.get(_).isDefined)

  // ---- reading ----------------------------------------------------------------------------

  private final class TooMany(m: String) extends RuntimeException(m)

  private def readAll(url: String, layout: RedisLayout): IO[ApiError, (String, List[SourceJob], List[SourceFound])] =
    ZIO.fromEither(check(layout)).mapError(m => BadRequest(s"layout ${layout.name}: $m")) *>
      ZIO.scoped {
        for
          redis   <- connect(url)
          (r, where) = redis
          read    <- ZIO.attemptBlocking(layout.sources.map(s => Reader(r, layout, s).read()))
                       .mapError {
                         case e: TooMany => BadRequest(e.getMessage)
                         case e          => BadRequest(s"could not read the jobs at $where: ${clean(e, url)}")
                       }
          version <- ZIO.attemptBlocking(r.version).orElseSucceed(None)
          jobs     = read.flatMap(_._1).distinctBy(j => (j.queue, j.id))
          _       <- ZIO.when(jobs.size > maxJobs)(ZIO.fail(BadRequest(
                       s"$where has ${jobs.size} jobs for this layout; at most $maxJobs at a time (copy some sources first)")))
        yield (where + version.fold("")(v => s", Redis $v"), jobs, read.map(_._2))
      }

  /** One item of a key: a list element, a set member, a zset member with its score, a hash value. */
  private final case class Item(text: String, score: Option[Double], field: Option[String])

  /** Reads one source of a layout. */
  private final case class Reader(r: ReadOnly, layout: RedisLayout, source: JobSource):
    private val f       = layout.fields
    private val capture = regex(source.key)

    def read(): (List[SourceJob], SourceFound) =
      val keys = if source.key.exists(c => c == '*' || c == '{') then r.keys(glob(source.key), maxKeys + 1)
                 else List(source.key).filter(r.kind(_) != "none")
      if keys.size > maxKeys then throw TooMany(s"${source.key} matches more than $maxKeys keys: make it narrower")
      val typed    = keys.map(k => k -> r.kind(k))
      val ours     = typed.collect { case (k, t) if t == source.kind => k }.sorted
      val items    = ours.flatMap(key => r.items(key, source.kind, maxJobs + 1).map(key -> _))
      if items.size > maxJobs then throw TooMany(s"${source.key} holds more than $maxJobs items; at most $maxJobs at a time")
      val results  = items.map(job)
      val jobs     = results.collect { case Right(j) => j }
      val problems = results.collect { case Left(p) => p }
      (jobs, SourceFound(source.key, source.state, ours.size, jobs.size, problems.size, typed.size - ours.size,
        problems.headOption))

    private def job(key: String, item: Item): Either[String, SourceJob] =
      val queueName = capture.flatMap(_.findFirstMatchIn(key).map(_.group(1))).filter(_.nonEmpty)
      for
        whole <- source.byId match
                   case Some(at) =>
                     val bodyKey = at.replace("{queue}", queueName.getOrElse("")).replace("{id}", item.text)
                     r.body(bodyKey).toRight(s"no job at $bodyKey")
                   case None => item.text.fromJson[Json].left.map(_ => s"not JSON: ${item.text.take(40)}")
        body  <- source.inner.fold(Right(whole))(p => at(whole, p).toRight(s"no '$p' in the item"))
        ctx    = Ctx(source.byId.map(_ => item.text), item.score, key, item.field)
        queue <- queueName.orElse(first(body, f.queue, ctx)).toRight(s"no queue at ${f.queue.mkString(" or ")}")
        handler <- first(body, f.handler, ctx).toRight(s"no handler at ${f.handler.mkString(" or ")}")
      yield
        val timed = source.state == Scheduled || source.state == Retry
        val sum   = f.runAt.flatMap(p => value(body, p, ctx).flatMap(number))
        SourceJob(
          id = first(body, f.id, ctx).getOrElse(digest(key + "\n" + item.text)),
          queue = queue,
          handler = handler,
          state = source.state,
          payload = f.payload.view.flatMap(p => value(body, p, ctx)).headOption.map(payloadOf).getOrElse(Map.empty),
          runAt = Option.when(timed && sum.nonEmpty)((sum.sum * (if f.runAtInSeconds then 1000 else 1)).toLong),
          attempts = f.attempts.view.flatMap(p => value(body, p, ctx).flatMap(number)).headOption.fold(0)(_.toInt),
          key = key
        )

  // ---- paths ------------------------------------------------------------------------------

  private final case class Ctx(id: Option[String], score: Option[Double], key: String, field: Option[String])

  /** JSON in a text value is read as JSON. */
  private def opened(j: Json): Json = j match
    case Json.Str(s) if s.trim.startsWith("{") || s.trim.startsWith("[") => s.fromJson[Json].getOrElse(j)
    case other => other

  /** The value at a dotted path: object fields by name, array items by number. */
  def at(json: Json, path: String): Option[Json] =
    path.split('.').foldLeft(Option(json)) { (cur, step) =>
      cur.map(opened).flatMap {
        case Json.Obj(fields) => fields.collectFirst { case (`step`, v) => v }
        case Json.Arr(items)  => step.toIntOption.flatMap(items.lift)
        case _                => None
      }
    }.map(opened).filterNot(_ == Json.Null)

  private def value(body: Json, path: String, ctx: Ctx): Option[Json] = path match
    case "@id"    => ctx.id.map(Json.Str(_))
    case "@score" => ctx.score.map(s => Json.Num(BigDecimal(s)))
    case "@key"   => Some(Json.Str(ctx.key))
    case "@field" => ctx.field.map(Json.Str(_))
    case p        => at(body, p)

  private def first(body: Json, paths: List[String], ctx: Ctx): Option[String] =
    paths.view.flatMap(p => value(body, p, ctx)).map(text).find(_.trim.nonEmpty)

  private def number(j: Json): Option[Double] = j match
    case Json.Num(n) => Some(n.doubleValue)
    case Json.Str(s) => s.trim.toDoubleOption
    case _           => None

  private def text(v: Json): String = v match
    case Json.Str(s)  => s
    case Json.Null    => ""
    case Json.Num(n)  => n.stripTrailingZeros.toPlainString
    case Json.Bool(b) => b.toString
    case other        => other.toJson

  /** A job payload from JSON: an object's fields, or the arguments of a list as arg1, arg2...
    * Text stays text; numbers and booleans become text; nested values stay JSON. */
  def payloadOf(json: Json): Map[String, String] = opened(json) match
    case Json.Obj(fields) => fields.toList.filterNot(_._1.startsWith("_aj_")).map((k, v) => k -> text(v)).toMap
    case Json.Arr(Chunk(single: Json.Obj)) => payloadOf(single)
    case Json.Arr(items) => items.toList.zipWithIndex.map((v, i) => s"arg${i + 1}" -> text(v)).toMap
    case Json.Null => Map.empty
    case other     => Map("arg1" -> text(other))

  private def digest(s: String): String =
    MessageDigest.getInstance("SHA-1").digest(s.getBytes("UTF-8")).take(8).map(b => f"$b%02x").mkString

  /** A key pattern as a Redis SCAN pattern: {queue} and * match anything. */
  def glob(key: String): String =
    key.split("\\{queue\\}", -1).map(_.flatMap {
      case c @ ('?' | '[' | ']' | '\\') => s"\\$c"
      case c                           => c.toString
    }).mkString("*")

  /** A key pattern as a regex whose group 1 is the queue. */
  private def regex(key: String): Option[Regex] =
    Option.when(key.contains("{queue}")) {
      val parts = key.split("\\{queue\\}", -1).map(_.split("\\*", -1).map(Pattern.quote).mkString(".*"))
      ("^" + parts.mkString("(.+?)") + "$").r
    }

  // ---- Redis, read only ------------------------------------------------------------------

  /** The only Redis calls this file makes: all of them read. */
  private final class ReadOnly(j: Jedis):
    def kind(key: String): String = j.`type`(key)

    def keys(pattern: String, limit: Int): List[String] =
      val out = scala.collection.mutable.LinkedHashSet.empty[String]
      pages((c, p) => j.scan(c, p.`match`(pattern)))(out += _)(out.size >= limit)
      out.toList

    def items(key: String, kind: String, limit: Int): List[Item] = kind match
      case "list" =>
        val n = math.min(j.llen(key), limit.toLong)
        (0L until n by 1000).toList.flatMap(i => j.lrange(key, i, i + 999).asScala.map(Item(_, None, None)))
      case "zset" =>
        val n = math.min(j.zcard(key), limit.toLong)
        (0L until n by 1000).toList.flatMap(i =>
          j.zrangeWithScores(key, i, i + 999).asScala.map(t => Item(t.getElement, Some(t.getScore), None)))
      case "set" =>
        val out = List.newBuilder[Item]
        var n   = 0
        pages((c, p) => j.sscan(key, c, p)) { m => out += Item(m, None, None); n += 1 }(n >= limit)
        out.result()
      case "hash" =>
        val out = List.newBuilder[Item]
        var n   = 0
        pages((c, p) => j.hscan(key, c, p)) { e => out += Item(e.getValue, None, Some(e.getKey)); n += 1 }(n >= limit)
        out.result()
      case _ => Option(j.get(key)).map(Item(_, None, None)).toList

    /** A job kept at its own key: a hash (its fields) or JSON text. */
    def body(key: String): Option[Json] = kind(key) match
      case "hash" =>
        Some(Json.Obj(Chunk.fromIterable(j.hgetAll(key).asScala.toList.sortBy(_._1).map((k, v) => k -> (Json.Str(v): Json)))))
      case "string" => Option(j.get(key)).map(t => t.fromJson[Json].getOrElse(Json.Str(t)))
      case _        => None

    def version: Option[String] =
      j.info("server").linesIterator.find(_.startsWith("redis_version:")).map(_.drop(14).trim)

    private def pages[A](call: (String, ScanParams) => ScanResult[A])(each: A => Unit)(stop: => Boolean): Unit =
      val params = ScanParams().count(1000)
      var cursor = ScanParams.SCAN_POINTER_START
      while
        val page = call(cursor, params)
        page.getResult.asScala.foreach(each)
        cursor = page.getCursor
        cursor != ScanParams.SCAN_POINTER_START && !stop
      do ()

  /** host:port/db, without user or password. */
  private def describe(uri: URI): String =
    val db = Option(uri.getPath).map(_.stripPrefix("/")).filter(_.nonEmpty).getOrElse("0")
    s"${uri.getHost}:${if uri.getPort > 0 then uri.getPort else 6379}/$db"

  private def connect(url: String): ZIO[Scope, ApiError, (ReadOnly, String)] =
    for
      uri   <- ZIO.attempt(URI(url.trim)).filterOrFail(u =>
                 (u.getScheme == "redis" || u.getScheme == "rediss") && u.getHost != null)(())
                 .orElseFail(BadRequest("the Redis URL should look like redis://[:password@]host:6379[/db]"))
      where  = describe(uri)
      db    <- ZIO.fromOption(where.split("/").last.toIntOption).orElseFail(BadRequest("the database in the Redis URL is not a number"))
      jedis <- ZIO.acquireRelease(ZIO.attemptBlocking {
                 val info = Option(uri.getRawUserInfo).getOrElse("")
                 val (user, pass) = info.split(":", 2) match
                   case Array(u, p) => (Option(u).filter(_.nonEmpty), Option(p).filter(_.nonEmpty))
                   case Array(p)    => (None, Option(p).filter(_.nonEmpty))
                 def decode(s: String) = java.net.URLDecoder.decode(s, "UTF-8")
                 val config = DefaultJedisClientConfig.builder()
                   .ssl(uri.getScheme == "rediss")
                   .user(user.map(decode).orNull).password(pass.map(decode).orNull)
                   .database(db)
                   .connectionTimeoutMillis(5000).socketTimeoutMillis(30000)
                   .build()
                 val j = Jedis(HostAndPort(uri.getHost, if uri.getPort > 0 then uri.getPort else 6379), config)
                 j.ping()
                 j
               }.mapError(e => BadRequest(s"could not connect to Redis at $where: ${clean(e, url)}")))(j =>
                 ZIO.attemptBlocking(j.close()).ignore)
    yield (ReadOnly(jedis), where)

  // An error text must not repeat the URL, which may hold a password.
  private def clean(e: Throwable, url: String): String =
    Option(e.getMessage).getOrElse(e.getClass.getSimpleName).replace(url, "the Redis URL")
