// Unique jobs: one job per key while it holds the key (waiting, until it ended, or for a
// time window), a 409 naming the holder or the holder itself as the answer, a key built
// from payload fields, and the same answers after a restart and from an old log.
package zstrawberries

import java.nio.file.{Files, Path}
import zio.*
import zio.json.*
import zio.json.ast.Json
import zio.test.*
import zstrawberries.TestKit.*
import zstrawberries.cluster.Protocol
import zstrawberries.engine.*
import zstrawberries.model.*
import zstrawberries.store.*

object UniqueSpec extends ZIOSpecDefault:
  val noop = JobHandler("noop", _ => ZIO.unit)
  def gated(gate: Promise[Nothing, Unit]) = JobHandler("gated", _ => gate.await)
  def setup(handlers: JobHandler*) = Setup(List(queue("q")), handlers.toList, Nil)

  def unique(key: String, scope: UniqueScope = UniqueScope.Active,
      onConflict: OnConflict = OnConflict.Reject, window: Option[Long] = None) =
    request("q", "gated").copy(uniqueKey = Some(key),
      unique = Some(UniqueOptions(scope = scope, windowSeconds = window, onConflict = onConflict)))

  def conflict(e: ApiError): Option[(String, Option[String])] = e match
    case ApiError.Conflict(m, id) => Some(m -> id)
    case _                        => None

  def spec = suite("unique jobs")(
    test("scope Active: a second job is a 409 naming the first; after it ended the key is free") {
      for
        gate   <- Promise.make[Nothing, Unit]
        e      <- engine(setup(gated(gate)))
        first  <- enqueue(e, unique("invoice-1"))
        _      <- waitForStatus(e, first.id, JobStatus.Running)
        second <- e.jobs.enqueue(unique("invoice-1")).flip
        other  <- enqueue(e, unique("invoice-2"))
        _      <- gate.succeed(())
        _      <- waitForStatus(e, first.id, JobStatus.Succeeded)
        third  <- enqueue(e, unique("invoice-1"))
        all    <- e.store.list(None, None, 100)
      yield assertTrue(
        conflict(second).exists(_._2.contains(first.id)),
        conflict(second).exists(_._1.contains("invoice-1")),
        other.id != first.id, third.id != first.id,
        all.size == 3,
        first.unique.contains(JobUnique("invoice-1", UniqueScope.Active, None))
      )
    },
    test("onConflict ReturnExisting answers with the job that holds the key") {
      for
        gate  <- Promise.make[Nothing, Unit]
        e     <- engine(setup(gated(gate)))
        first <- enqueue(e, unique("k", onConflict = OnConflict.ReturnExisting))
        again <- enqueue(e, unique("k", onConflict = OnConflict.ReturnExisting))
        _     <- gate.succeed(())
        count <- e.store.list(None, None, 100).map(_.size)
      yield assertTrue(again.id == first.id, count == 1)
    },
    test("scope Queued: the key is free once the job has started") {
      for
        gate   <- Promise.make[Nothing, Unit]
        e      <- engine(setup(gated(gate)))
        later  <- enqueue(e, unique("q-key", UniqueScope.Queued).copy(delaySeconds = Some(60)))
        dup    <- e.jobs.enqueue(unique("q-key", UniqueScope.Queued)).flip
        _      <- e.jobs.delete(later.id)
        first  <- enqueue(e, unique("q-key", UniqueScope.Queued))
        _      <- waitForStatus(e, first.id, JobStatus.Running)
        second <- enqueue(e, unique("q-key", UniqueScope.Queued))
        _      <- gate.succeed(())
      yield assertTrue(conflict(dup).exists(_._2.contains(later.id)), second.id != first.id)
    },
    test("scope Window: the key is held for the window, even after the job ended") {
      for
        gate  <- Promise.make[Nothing, Unit]
        _     <- gate.succeed(())
        e     <- engine(setup(gated(gate)))
        first <- enqueue(e, unique("w", UniqueScope.Window, window = Some(1)))
        _     <- waitForStatus(e, first.id, JobStatus.Succeeded)
        dup   <- e.jobs.enqueue(unique("w", UniqueScope.Window, window = Some(1))).flip
        _     <- ZIO.sleep(1100.millis)
        after <- enqueue(e, unique("w", UniqueScope.Window, window = Some(1)))
      yield assertTrue(conflict(dup).exists(_._2.contains(first.id)), after.id != first.id)
    },
    test("a key from payload fields: same handler and values clash, other values do not") {
      def req(user: String, note: String) =
        request("q", "gated", "user" -> user, "note" -> note)
          .copy(unique = Some(UniqueOptions(fields = List("user"))))
      for
        gate  <- Promise.make[Nothing, Unit]
        e     <- engine(setup(gated(gate)))
        first <- enqueue(e, req("7", "a"))
        dup   <- e.jobs.enqueue(req("7", "b")).flip
        other <- enqueue(e, req("8", "a"))
        _     <- gate.succeed(())
      yield assertTrue(
        first.unique.map(_.key).contains("""gated:{"user":"7"}"""),
        conflict(dup).exists(_._2.contains(first.id)),
        other.unique.map(_.key).contains("""gated:{"user":"8"}""")
      )
    },
    test("bad unique requests are a 400 and enqueue nothing") {
      for
        e     <- engine(setup(noop))
        both  <- e.jobs.enqueue(request("q", "noop", "a" -> "1").copy(uniqueKey = Some("k"),
                   unique = Some(UniqueOptions(fields = List("a"))))).flip
        win   <- e.jobs.enqueue(request("q", "noop").copy(uniqueKey = Some("k"),
                   unique = Some(UniqueOptions(scope = UniqueScope.Window)))).flip
        field <- e.jobs.enqueue(request("q", "noop").copy(
                   unique = Some(UniqueOptions(fields = List("missing"))))).flip
        long  <- e.jobs.enqueue(request("q", "noop").copy(uniqueKey = Some("x" * 501))).flip
        count <- e.store.list(None, None, 10).map(_.size)
      yield assertTrue(
        List(both, win, field, long).forall(_.isInstanceOf[ApiError.BadRequest]),
        both.message.contains("not both"), win.message.contains("windowSeconds"), count == 0)
    },
    test("many enqueues of one key at the same time: exactly one job gets in") {
      for
        gate    <- Promise.make[Nothing, Unit]
        e       <- engine(setup(gated(gate)))
        answers <- ZIO.foreachPar(1 to 50)(_ => e.jobs.enqueue(unique("race")).either)
        _       <- gate.succeed(())
        count   <- e.store.list(None, None, 100).map(_.size)
      yield assertTrue(answers.count(_.isRight) == 1, count == 1)
    },
    test("a bulk enqueue counts rows whose key is held as existing") {
      for
        gate <- Promise.make[Nothing, Unit]
        e    <- engine(setup(gated(gate)))
        res  <- e.jobs.enqueueMany(BulkEnqueue("q", "gated",
                  List(Map("u" -> "1"), Map("u" -> "2"), Map("u" -> "1")),
                  unique = Some(UniqueOptions(fields = List("u")))))
                  .mapError(e => RuntimeException(e.message))
        _    <- gate.succeed(())
        all  <- e.store.list(None, None, 10)
      yield assertTrue(res.enqueued == 2, res.existing == 1, all.size == 2)
    },
    test("running an ended job again by hand is a 409 while another job holds its key") {
      for
        gate   <- Promise.make[Nothing, Unit]
        boom    = JobHandler("boom", _ => ZIO.fail(RuntimeException("no")))
        e      <- engine(setup(gated(gate), boom))
        failed <- enqueue(e, request("q", "boom").copy(uniqueKey = Some("r")))
        _      <- waitForStatus(e, failed.id, JobStatus.Failed)
        holder <- enqueue(e, unique("r"))
        again  <- e.jobs.retry(failed.id).flip
        many   <- e.jobs.retryMany(RetryJobs(ids = List(failed.id)))
        _      <- gate.succeed(())
        _      <- waitForStatus(e, holder.id, JobStatus.Succeeded)
        later  <- e.jobs.retry(failed.id).either
      yield assertTrue(
        conflict(again).exists(_._2.contains(holder.id)),
        many.retried == 0, many.skipped == 1,
        later.isRight)
    },
    test("a recurring unique job skips a run while its last run still holds the key") {
      for
        gate     <- Promise.make[Nothing, Unit]
        e        <- engine(setup(gated(gate)))
        template <- enqueue(e, unique("tick").copy(everySeconds = Some(1)))
        one      <- e.jobs.enqueue(unique("tick")).flip // the template holds its key
        _        <- ZIO.sleep(2500.millis)
        runs     <- e.store.list(None, None, 100).map(_.filter(_.id != template.id))
        lines    <- e.store.timeline(template.id).map(_.map(_.message))
        _        <- gate.succeed(())
      yield assertTrue(
        conflict(one).exists(_._2.contains(template.id)),
        runs.size == 1, // the first run hangs on the gate; later runs were skipped
        runs.head.unique.map(_.key).contains("tick"),
        lines.exists(_.contains("run skipped"))
      )
    },
    test("after a restart (a new engine on the same log) the key is still held") {
      for
        dir    <- ZIO.attempt(Files.createTempDirectory("zs-unique"))
        config  = LogStoreConfig.default(dir.toString)
        first  <- ZIO.scoped(LogStore.make(config).flatMap(store =>
                    engine(setup(noop), store).flatMap(e =>
                      enqueue(e, request("q", "noop")
                        .copy(uniqueKey = Some("boot"), delaySeconds = Some(600))))))
        again  <- ZIO.scoped(LogStore.make(config).flatMap(store =>
                    engine(setup(noop), store).flatMap(e =>
                      e.jobs.enqueue(request("q", "noop").copy(uniqueKey = Some("boot"))).flip)))
      yield assertTrue(conflict(again).exists(_._2.contains(first.id)))
    },
    test("an old log (jobs without the new fields) replays: priority 5, no key, no limits") {
      // A job line as 0.10.0 wrote it: today's line without the fields added since.
      val added =
        Set("priority", "unique", "maxRuntimeSeconds", "stuckAfterSeconds", "runStartedAt")
      val today = Job("j1", "q", "noop", Map.empty, None, JobStatus.Enqueued, 0, 1, None, None,
        None, None, None, 1, 1)
      val old   = today.toJsonAST.toOption.collect { case o: Json.Obj =>
        Json.Obj(o.fields.filterNot((k, _) => added(k)))
      }.get
      val line  = Json.Obj("JobSaved" -> Json.Obj("job" -> old)).toJson
      val entry = line.fromJson[LogEntry]
      val state = entry.toOption.toList.foldLeft(MemoryState.empty(10))(LogEntry.applyTo)
      val job   = state.jobs.get("j1")
      val back  = job.map(_.copy(unique = Some(JobUnique("k", UniqueScope.Active, None))))
      val again = back.map(j => (LogEntry.JobSaved(j): LogEntry).toJson.fromJson[LogEntry])
      assertTrue(
        !added.exists(f => line.contains(s"\"$f\"")),
        entry.isRight,
        job.exists(j => j.priority == Priority.normal && j.unique.isEmpty &&
          j.maxRuntimeSeconds.isEmpty && j.stuckAfterSeconds.isEmpty && j.runStartedAt.isEmpty),
        state.uniques.isEmpty,
        again.exists(_.isRight)
      )
    },
    test("old queue settings replay with the new ones at their defaults") {
      val json = """{"name":"q","strategy":"BackPressure","partitions":1,"maxAttempts":1,""" +
        """"backoffMillis":10,"timeoutSeconds":30}"""
      val q    = json.fromJson[QueueConfig]
      assertTrue(q.exists(c => c.killAfterSeconds == 30 && c.agingSeconds == 60 &&
        c.maxRuntimeSeconds.isEmpty && c.stuckAfterSeconds.isEmpty))
    },
    test("until every cluster node knows protocol 4, a unique enqueue is a 409; others work") {
      for
        e      <- engineAt(setup(noop), version = Protocol.uniqueAndStuck - 1)
        no     <- e.jobs.enqueue(request("q", "noop").copy(uniqueKey = Some("k"))).flip
        plain  <- enqueue(e, request("q", "noop").copy(priority = Some(9)))
        count  <- e.store.list(None, None, 10).map(_.size)
      yield assertTrue(
        conflict(no).exists(_._1.contains("upgraded")), plain.priority == 9, count == 1)
    },
    test("a flow or race step can not be unique") {
      for
        e   <- engine(setup(noop))
        err <- e.jobs.buildPart(request("q", "noop").copy(uniqueKey = Some("k"))).flip
      yield assertTrue(err.isInstanceOf[ApiError.BadRequest])
    }
  ) @@ TestKit.aspects
