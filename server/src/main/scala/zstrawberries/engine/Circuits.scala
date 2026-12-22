// The circuit breakers of one engine, one per downstream host or named service
// (docs/circuit-breaker.md). A service key ("service:urmcore") stands for a host where a job
// names the upstream it depends on (payload `service`, or `service` in an app's failure).
//   - Every HTTP side effect of a job (ctx.http with a URL in its name) is recorded for its
//     host; failures that count (failOn) may open the host's circuit (see Breaker).
//   - A job is known to call a host when its queue lists the host (`hosts`), when it is a
//     webhook job whose url is on the host, or when an earlier attempt of it failed there.
//   - A worker asks `admit` before a job starts, and the runner before every retry. A job
//     whose host is open is held: it goes back to Enqueued, its attempts as they were, and
//     waits here (not in its queue, so it holds no worker). When the circuit goes half-open,
//     up to `trialCalls` held jobs go back to their queue as trials; when it closes, all do.
//   - Settings and states set by hand are in the project's log (CircuitBook); the automatic
//     state is in memory: a restart or a new leader starts every circuit closed.
package zstrawberries.engine

import zio.*
import zstrawberries.model.*
import zstrawberries.model.ApiError.*
import zstrawberries.model.CircuitState.*
import zstrawberries.store.JobStore

final class Circuits(
    store: JobStore,
    recorder: Recorder,
    labels: JobMetrics.Labels,
    clusterVersion: () => Int,
    scope: Scope,                                // the engine's: jobs go back to queues there
    breakers: Ref[Map[String, Breaker]],
    parked: Ref[Map[String, Circuits.Held]],     // job id -> the held job
    sticky: Ref[Map[String, Set[String]]],       // job id -> hosts it failed on (this run)
    trialSent: Ref[Map[String, Long]],           // host -> when held jobs last went as trials
    push: Promise[Nothing, Job => UIO[Boolean]]  // QueueManager.push, set once it is made
):
  import Circuits.*

  /** Set once the queues exist: how a held job goes back to its queue. */
  def attach(back: Job => UIO[Boolean]): UIO[Unit] = push.succeed(back).unit

  // ---- what the engine asks ----

  /** The hosts a job is known to call: its queue's `hosts`, a webhook job's url, and the
    * hosts it failed on in this run. */
  def hostsOf(job: Job, config: QueueConfig): UIO[Set[String]] =
    sticky.get.map(_.getOrElse(job.id, Set.empty) ++ declared(job, config))

  /** May the job start (or try again) now? Returns the hosts whose circuits hold it; empty:
    * it may go. In a half-open circuit it goes as one of at most `trialCalls` trials. */
  def admit(job: Job, config: QueueConfig): UIO[Set[String]] =
    hostsOf(job, config).flatMap { hosts =>
      if hosts.isEmpty then ZIO.succeed(Set.empty)
      else
        for
          book    <- store.circuits
          now     <- Time.now
          blocked <- breakers.modify { all =>
                       val decided = hosts.toList.map { h =>
                         val b = all.getOrElse(h, Breaker.fresh(h, now))
                         h -> (book.forced.get(h).map(_.force) match
                           case Some(CircuitForce.Open)   => None
                           case Some(CircuitForce.Closed) => Some(b)
                           case None                      => b.admit(job.id, book.settingsOf(h)))
                       }
                       val no = decided.collect { case (h, None) => h }.toSet
                       if no.nonEmpty then (no, all)
                       else (no, all ++ decided.collect { case (h, Some(b)) => h -> b })
                     }
        yield blocked
    }

  /** An attempt of the job ended: its trial places in half-open circuits are free again. */
  def done(jobId: String): UIO[Unit] =
    breakers.update(all =>
      if !all.valuesIterator.exists(_.claims.contains(jobId)) then all
      else all.map((h, b) => h -> b.release(jobId)))

  /** The job has ended for good: the hosts it failed on are forgotten. */
  def forget(jobId: String): UIO[Unit] =
    sticky.update(m => if m.contains(jobId) then m - jobId else m)

  /** One call of a job to a host: `error` is None when it worked. */
  def record(jobId: String, host: String, error: Option[Throwable]): UIO[Unit] =
    for
      book   <- store.circuits
      now    <- Time.now
      s       = book.settingsOf(host)
      failure = error.filter(e => s.failOn.contains(HostNames.classify(e))).map(messageOf)
      forced  = book.forced.contains(host)
      move   <- breakers.modify { all =>
                  val b            = all.getOrElse(host, Breaker.fresh(host, now))
                  val (next, move) = b.record(now, failure, s)
                  // A state set by hand wins: the call is counted, the state stays.
                  val kept =
                    if !forced then next
                    else next.copy(state = b.state, since = b.since, openSince = b.openSince,
                      streak = b.streak, retryAt = b.retryAt, claims = b.claims,
                      trialOk = b.trialOk, trips = b.trips, reason = b.reason)
                  (if forced then None else move, trim(all.updated(host, kept)))
                }
      _      <- ZIO.when(failure.isDefined)(
                  sticky.update(m => m.updated(jobId, m.getOrElse(jobId, Set.empty) + host)))
      _      <- ZIO.foreachDiscard(move)(moved(host, _))
    yield ()

  /** Holds a job (status Enqueued) until none of its hosts' circuits is open. */
  def park(job: Job, hosts: Set[String]): UIO[Unit] =
    for
      now <- Time.now
      had <- parked.modify(m =>
               val since = m.get(job.id).fold(now)(_.at)
               (m.contains(job.id), m.updated(job.id, Held(job, hosts, since))))
      _   <- ZIO.unless(had)(recorder.note(job.id, EventKind.Log,
               s"held: the circuit for ${hosts.toList.sorted.mkString(", ")} is open; the job " +
                 "goes back to its queue when it closes (no attempt is counted while it waits)"))
      _   <- heldGauge
    yield ()

  /** Jobs of a queue (or of all) are no longer held: they were drained. */
  def drop(queue: Option[String]): UIO[Unit] =
    parked.update(_.filterNot((_, h) => queue.forall(_ == h.job.queue))) *> heldGauge

  def heldIn(queue: String): UIO[Int] = parked.get.map(_.valuesIterator.count(_.job.queue == queue))

  /** Moves open circuits whose time is over to half-open, and sends held jobs back. */
  def tick: UIO[Unit] =
    for
      now   <- Time.now
      book  <- store.circuits
      moves <- breakers.modify { all =>
                 val stepped = all.map((h, b) =>
                   h -> (if book.forced.contains(h) then (b, None) else b.tick(now)))
                 (stepped.toList.collect { case (h, (_, Some(m))) => h -> m },
                   stepped.map((h, p) => h -> p._1))
               }
      _     <- ZIO.foreachDiscard(moves)(moved)
      _     <- sendBack(now, book)
    yield ()

  // A held job goes back when none of its hosts is open; through a half-open circuit only
  // as a trial: at most its free trial places, and once a second, so trials that did not
  // reach the host yet are not outrun by more.
  private def sendBack(now: Long, book: CircuitBook): UIO[Unit] =
    parked.get.flatMap { waiting =>
      if waiting.isEmpty then ZIO.unit
      else
        for
          all    <- breakers.get
          picked <- trialSent.modify { last =>
                      def stateOf(h: String) = effective(h, all.get(h), book)
                      val free0 = all.collect {
                        case (h, b)
                            if stateOf(h) == HalfOpen && last.get(h).forall(now - _ >= 1000) =>
                          h -> (book.settingsOf(h).trialCalls.max(1) - b.claims.size).max(0)
                      }
                      val oldest = waiting.values.toList.sortBy(_.at)
                      val (out, free) = oldest.foldLeft((List.empty[Held], free0)) {
                        case ((out, free), held) =>
                          val states = held.hosts.toList.map(h => h -> stateOf(h))
                          val half   = states.collect { case (h, HalfOpen) => h }
                          val room   = half.forall(h => free.getOrElse(h, 0) > 0)
                          if states.exists(_._2 == Open) || !room then (out, free)
                          else (held :: out, half.foldLeft(free)((f, h) => f.updated(h, f(h) - 1)))
                      }
                      val used = free0.keySet.filter(h => free.get(h) != free0.get(h))
                      (out.reverse, last ++ used.map(_ -> now))
                    }
          _      <- parked.update(_ -- picked.map(_.job.id))
          _      <- ZIO.foreachDiscard(picked)(goBack)
          _      <- ZIO.when(picked.nonEmpty)(heldGauge)
        yield ()
    }

  private def goBack(held: Held): UIO[Unit] =
    store.get(held.job.id).flatMap {
      case Some(job) if job.status == JobStatus.Enqueued =>
        val again =
          for
            _  <- recorder.note(job.id, EventKind.Log,
                    s"the circuit for ${held.hosts.toList.sorted.mkString(", ")} lets it through " +
                      "again: back in its queue")
            in <- push.await.flatMap(_(job))
            _  <- ZIO.unless(in)(park(job, held.hosts)) // a full queue: it stays held
          yield ()
        again.forkIn(scope).unit
      case _ => ZIO.unit // deleted or cancelled meanwhile
    }

  // ---- what the API does ----

  def overview: UIO[CircuitOverview] =
    for
      list <- views
      book <- store.circuits
      held <- parked.get.map(_.size)
    yield CircuitOverview(list, book.defaultSettings, held)

  /** Every known host: those calls went to, those with settings or a state set by hand. */
  def views: UIO[List[CircuitInfo]] =
    for
      now  <- Time.now
      book <- store.circuits
      all  <- breakers.get
      held <- parked.get
    yield (all.keySet ++ book.hosts.keySet ++ book.forced.keySet).toList.sorted
      .map(h => info(h, all.get(h), book, held, now))

  def view(host: String): IO[ApiError, CircuitInfo] =
    for
      h    <- hostName(host)
      list <- views
      one  <- ZIO.fromOption(list.find(_.host == h))
                .orElseFail(NotFound(s"no circuit for '$h': no job called it yet"))
    yield one

  /** Sets the state by hand (kept until a reset). */
  def force(host: String, to: CircuitForce): IO[ApiError, CircuitInfo] =
    for
      h   <- hostName(host)
      _   <- gate
      now <- Time.now
      _   <- save(CircuitChange.Forced(h, Some(to), now))
      _   <- breakers.update(all =>
               val b = all.getOrElse(h, Breaker.fresh(h, now))
               all.updated(h, if to == CircuitForce.Closed then b.close(now)._1 else b))
      _   <- stateGauge(h)
      _   <- ZIO.logInfo(s"circuit for $h of project ${labels.project} forced " +
               to.toString.toLowerCase)
      _   <- store.circuits.flatMap(sendBack(now, _)).unless(to == CircuitForce.Open)
      out <- view(h)
    yield out

  /** Back to automatic and closed, with fresh counts. */
  def reset(host: String): IO[ApiError, CircuitInfo] =
    for
      h    <- hostName(host)
      book <- store.circuits
      now  <- Time.now
      _    <- ZIO.when(book.forced.contains(h))(gate *> save(CircuitChange.Forced(h, None, now)))
      _    <- breakers.update(all =>
                all.updated(h, Breaker.fresh(h, now).copy(trips = all.get(h).fold(0L)(_.trips))))
      _    <- stateGauge(h)
      _    <- ZIO.logInfo(s"circuit for $h of project ${labels.project} reset: closed, automatic")
      next <- store.circuits
      _    <- sendBack(now, next)
      out  <- view(h)
    yield out

  def saveDefaults(s: CircuitSettings): IO[ApiError, CircuitSettings] =
    for
      ok <- ZIO.fromEither(check(s)).mapError(BadRequest(_))
      _  <- gate
      _  <- save(CircuitChange.DefaultsSaved(ok))
    yield ok

  def saveHost(host: String, s: Option[CircuitSettings]): IO[ApiError, CircuitInfo] =
    for
      h  <- hostName(host)
      ok <- ZIO.foreach(s)(x => ZIO.fromEither(check(x)).mapError(BadRequest(_)))
      _  <- gate
      _  <- save(CircuitChange.HostSaved(h, ok))
      now <- Time.now
      _  <- breakers.update(all =>
              if all.contains(h) then all else all.updated(h, Breaker.fresh(h, now)))
      out <- view(h)
    yield out

  private def gate: IO[ApiError, Unit] =
    val reached = clusterVersion()
    val needed  = zstrawberries.cluster.Protocol.circuits
    ZIO.when(reached < needed)(ZIO.fail(Conflict(
      "the cluster is being upgraded: circuit settings and forced states can be changed once " +
        s"every node runs 0.13.0 or newer (cluster version $needed, now $reached)"))).unit

  private def save(change: CircuitChange): IO[ApiError, Unit] =
    store.saveCircuit(change)
      .mapError(e => Conflict(s"the change was not stored: ${e.getMessage}; retry"))

  // ---- state changes, metrics ----

  private def moved(host: String, m: Breaker.Move): UIO[Unit] =
    val text = s"circuit for $host of project ${labels.project}: ${m.from} to ${m.to}: ${m.why}"
    for
      _ <- if m.to == Open then ZIO.logWarning(text + "; jobs that call it are held")
           else ZIO.logInfo(text)
      _ <- ZIO.when(m.to == Open)(JobMetrics.circuitTripped(labels, host))
      _ <- stateGauge(host)
    yield ()

  private def stateGauge(host: String): UIO[Unit] =
    for
      book <- store.circuits
      b    <- breakers.get.map(_.get(host))
      _    <- JobMetrics.circuitState(labels, host, effective(host, b, book))
    yield ()

  private def heldGauge: UIO[Unit] = parked.get.flatMap(m => JobMetrics.circuitHeld(labels, m.size))

  /** Every gauge again (sampled with the queues), and 0 when the engine stops. */
  def gauges: UIO[Unit] =
    breakers.get.flatMap(all => ZIO.foreachDiscard(all.keys)(stateGauge)) *> heldGauge

  def zeroGauges: UIO[Unit] =
    breakers.get.flatMap(all => ZIO.foreachDiscard(all.keys)(h =>
      JobMetrics.circuitState(labels, h, Closed))) *> JobMetrics.circuitHeld(labels, 0)

object Circuits:
  /** A held job, the hosts it waits for, and since when. */
  final case class Held(job: Job, hosts: Set[String], at: Long)

  /** The built-in handler whose payload `url` names the host it calls. */
  val webhookHandler = "webhook"

  /** How often open circuits are checked for their time and held jobs sent back. */
  val tickEvery: Duration = 250.millis

  /** At most this many hosts are remembered; closed ones called longest ago go first. */
  val maxHosts = 1000

  def make(store: JobStore, recorder: Recorder, labels: JobMetrics.Labels,
      clusterVersion: () => Int): URIO[Scope, Circuits] =
    for
      scope    <- ZIO.scope
      breakers <- Ref.make(Map.empty[String, Breaker])
      parked   <- Ref.make(Map.empty[String, Held])
      sticky   <- Ref.make(Map.empty[String, Set[String]])
      sent     <- Ref.make(Map.empty[String, Long])
      push     <- Promise.make[Nothing, Job => UIO[Boolean]]
    yield Circuits(store, recorder, labels, clusterVersion, scope, breakers, parked, sticky, sent,
      push)

  /** The circuits a job declares by where it runs: its queue's `hosts`, and the service its
    * payload names (`service`), else a webhook's url host. */
  def declared(job: Job, config: QueueConfig): Set[String] =
    val service = job.payload.get("service").flatMap(HostNames.service)
    config.hosts.flatMap(HostNames.normal).toSet ++ service.orElse(
      Option.when(job.handler == webhookHandler)(job.payload.get("url").flatMap(HostNames.inText))
        .flatten)

  /** The state that counts: one set by hand, else the automatic one. */
  def effective(host: String, b: Option[Breaker], book: CircuitBook): CircuitState =
    book.forced.get(host).map(_.force) match
      case Some(CircuitForce.Open)   => Open
      case Some(CircuitForce.Closed) => Closed
      case None                      => b.fold(Closed)(_.state)

  def hostName(text: String): IO[ApiError, String] =
    ZIO.fromOption(HostNames.normal(text))
      .orElseFail(BadRequest(s"'$text' is not a host name; give one like api.stripe.com, " +
        "or a service like service:billing"))

  def info(host: String, b: Option[Breaker], book: CircuitBook, held: Map[String, Held],
      now: Long): CircuitInfo =
    val s      = book.settingsOf(host)
    val forced = book.forced.get(host)
    val state  = effective(host, b, book)
    val window = b.toList.flatMap(_.window).filter(_.at > now - s.windowSeconds * 1000L)
    val auto   = b.fold(Closed)(_.state)
    CircuitInfo(
      host = host,
      state = state,
      since = forced.filter(_ => state != auto).fold(b.fold(now)(_.since))(_.at),
      openSince = if state == Closed then None
                  else if state != auto then forced.map(_.at) else b.flatMap(_.openSince),
      forced = forced.map(_.force),
      forcedAt = forced.map(_.at),
      retryAt = if state == Open && forced.isEmpty then b.flatMap(_.retryAt) else None,
      calls = window.size,
      failures = window.count(_.failed),
      consecutiveFailures = b.fold(0)(_.consecutive),
      trips = b.fold(0L)(_.trips),
      held = held.valuesIterator.count(_.hosts.contains(host)),
      trials = if state == HalfOpen then b.fold(0)(_.claims.size) else 0,
      lastError = b.flatMap(_.lastError),
      lastCallAt = b.flatMap(_.lastCallAt),
      settings = s,
      custom = book.hosts.contains(host))

  /** Settings that make sense, with a message that says what to fix. */
  def check(s: CircuitSettings): Either[String, CircuitSettings] =
    def need(ok: Boolean, problem: => String): Either[String, Unit] =
      if ok then Right(()) else Left(problem)
    for
      _ <- need(s.failureRatePercent >= 0 && s.failureRatePercent <= 100,
             "failureRatePercent must be 0 (off) to 100")
      _ <- need(s.consecutiveFailures >= 0 && s.consecutiveFailures <= 10000,
             "consecutiveFailures must be 0 (off) to 10000")
      _ <- need(!s.enabled || s.failureRatePercent > 0 || s.consecutiveFailures > 0,
             "give failureRatePercent or consecutiveFailures (or enabled: false)")
      _ <- need(s.minCalls >= 1 && s.minCalls <= 100000, "minCalls must be 1 to 100000")
      _ <- need(s.windowSeconds >= 1 && s.windowSeconds <= 86400,
             "windowSeconds must be 1 to 86400")
      _ <- need(s.openSeconds >= 1 && s.openSeconds <= 86400, "openSeconds must be 1 to 86400")
      _ <- need(s.maxOpenSeconds >= s.openSeconds && s.maxOpenSeconds <= 604800,
             "maxOpenSeconds must be openSeconds to 604800 (a week)")
      _ <- need(s.trialCalls >= 1 && s.trialCalls <= 100, "trialCalls must be 1 to 100")
      _ <- need(s.failOn.nonEmpty, "failOn needs at least one kind of failure")
    yield s.copy(failOn = s.failOn.distinct)

  private def messageOf(e: Throwable): String =
    Redact.text(Option(e.getMessage).filter(_.nonEmpty).getOrElse(e.getClass.getSimpleName)).take(300)

  // Keeps at most maxHosts: the closed ones called longest ago go first.
  private def trim(all: Map[String, Breaker]): Map[String, Breaker] =
    if all.size <= maxHosts then all
    else
      val old = all.values.filter(_.state == Closed).toList
        .sortBy(_.lastCallAt.getOrElse(0L)).take(all.size - maxHosts).map(_.host)
      all -- old
