// Script workers and importing jobs from a file: reading CSV and JSON payloads, the line
// protocol of scripts, a script as a job handler (progress, error codes for retry rules,
// stop kills the process), and enqueueing many jobs at once (spread, idempotency).
package zstrawberries

import zio.*
import zio.test.*
import zstrawberries.TestKit.*
import zstrawberries.engine.*
import zstrawberries.model.*
import zstrawberries.store.InMemoryStore

object ScriptsSpec extends ZIOSpecDefault:
  val on = ScriptConfig(true, ScriptConfig.defaults)

  def scripted: ZIO[Scope, Throwable, Engine] =
    InMemoryStore.make().flatMap(store =>
      engine(Setup(List(queue("q", 2)), List(JobHandler("noop", _ => ZIO.unit)), Nil), store, on))

  val python = """
    |import json, sys
    |p = json.load(sys.stdin)
    |if p.get("fail"):
    |    print("error_code: " + p["fail"])
    |    sys.exit(3)
    |print("hello " + p.get("name", "?"))
    |print("progress: 60")
    |print("checkpoint: last=" + p.get("name", "?"))
    |""".stripMargin

  def created(e: Engine, name: String, lang: ScriptLanguage, code: String): Task[ScriptWorker] =
    e.scripts.create(NewScriptWorker(name, lang, code)).mapError(err => RuntimeException(err.message))

  def has(command: String): UIO[Boolean] = ScriptRunner.version(command).map(_.isDefined)

  def spec = suite("script workers and file import")(
    suite("payload files")(
      test("CSV with quotes, commas and empty cells") {
        val text = "name,email,note\nSara,sara@a.io,\"likes, commas\"\n\"Ali \"\"A\"\"\",,\"two\nlines\"\n\n"
        val rows = PayloadFile.parse("people.csv", text)
        val o    = PayloadFile.overview("CSV", rows.toOption.get)
        assertTrue(
          rows == Right(List(
            Map("name" -> "Sara", "email" -> "sara@a.io", "note" -> "likes, commas"),
            Map("name" -> "Ali \"A\"", "email" -> "", "note" -> "two\nlines"))),
          o.rows == 2, o.columns.find(_.name == "email").exists(_.filled == 1),
          o.problems.exists(_.contains("no email"))
        )
      },
      test("JSON arrays of objects; numbers become text") {
        val rows = PayloadFile.parse("x.json", """[{"to":"a@b.c","n":3,"vip":true},{"to":"d@e.f","n":4.50}]""")
        assertTrue(rows == Right(List(Map("to" -> "a@b.c", "n" -> "3", "vip" -> "true"), Map("to" -> "d@e.f", "n" -> "4.5"))))
      },
      test("bad files say what is wrong") {
        assertTrue(
          PayloadFile.parse("a.csv", "a,b\n1,2,3\n").left.exists(_.contains("more fields")),
          PayloadFile.parse("a.csv", "a,a\n1,2\n").left.exists(_.contains("same name")),
          PayloadFile.parse("a.csv", "a\n\"open\n").left.exists(_.contains("never closed")),
          PayloadFile.parse("a.json", """{"a":1}""").left.exists(_.contains("array")),
          PayloadFile.parse("a.csv", "a,b\n").left.exists(_.contains("no rows"))
        )
      }
    ),
    test("the line protocol") {
      import ScriptRunner.Signal.*
      assertTrue(
        ScriptRunner.signal("progress: 40") == Some(Progress(40)),
        ScriptRunner.signal("Progress: 140%") == Some(Progress(100)),
        ScriptRunner.signal("checkpoint: row = 12") == Some(Checkpoint("row", "12")),
        ScriptRunner.signal("error_code: card_declined now") == Some(ErrorCode("card_declined")),
        ScriptRunner.signal("hello") == None
      )
    },
    test("scripts are refused while the server does not run them") {
      for
        e   <- engine(Setup(List(queue("q")), Nil, Nil))
        out <- e.scripts.create(NewScriptWorker("w", ScriptLanguage.Python, "print(1)")).either
      yield assertTrue(out.left.exists(_.message.contains("ZSTRAWBERRIES_SCRIPTS")))
    },
    test("a Python script runs as a job: output, progress, checkpoints, error codes") {
      for
        ok   <- has("python3")
        res  <- if !ok then ZIO.succeed(assertCompletes) else
                  for
                    e     <- scripted
                    _     <- created(e, "greet", ScriptLanguage.Python, python)
                    taken <- e.scripts.create(NewScriptWorker("noop", ScriptLanguage.Python, python)).either
                    good  <- enqueue(e, request("q", "greet", "name" -> "Sara"))
                    done  <- waitForStatus(e, good.id, JobStatus.Succeeded)
                    lines <- e.store.timeline(good.id).map(_.map(_.message))
                    bad   <- enqueue(e, request("q", "greet", "fail" -> "no_user").copy(
                               retry = List(RetryRule("no_user", OnError.Fail))))
                    fail  <- waitForStatus(e, bad.id, JobStatus.Failed)
                    test  <- e.scripts.test("greet", ScriptTest(Map("name" -> "Ali"))).mapError(x => RuntimeException(x.message))
                    used  <- e.scripts.delete("greet").either
                  yield assertTrue(
                    taken.isLeft,
                    lines.contains("hello Sara"), done.progress == 60, done.checkpoints.get("last").contains("Sara"),
                    fail.errorCode.contains("no_user"), fail.attempts == 1,
                    test.ok, test.output.contains("hello Ali"), test.progress.contains(60),
                    used.isRight
                  )
      yield res
    },
    test("JavaScript and Ruby scripts run too") {
      for
        node <- has("node")
        ruby <- has("ruby")
        e    <- scripted
        js   <- ZIO.when(node)(e.scripts.test("x", ScriptTest(Map("n" -> "2"),
                  Some("let s='';process.stdin.on('data',d=>s+=d).on('end',()=>{const p=JSON.parse(s);console.log('n='+p.n);console.log('progress: 10')})"),
                  Some(ScriptLanguage.JavaScript))).mapError(x => RuntimeException(x.message)))
        rb   <- ZIO.when(ruby)(e.scripts.test("x", ScriptTest(Map("n" -> "3"),
                  Some("require 'json'\np = JSON.parse($stdin.read)\nputs \"n=#{p['n']}\"\nwarn 'oops'\nexit 2"),
                  Some(ScriptLanguage.Ruby))).mapError(x => RuntimeException(x.message)))
      yield assertTrue(
        js.forall(r => r.ok && r.output.contains("n=2") && r.progress.contains(10)),
        rb.forall(r => !r.ok && r.exitCode.contains(2) && r.output.contains("n=3") && r.error.exists(_.contains("oops")))
      )
    },
    test("Python and Ruby report progress while they run, without flush in the script") {
      for
        py  <- has("python3")
        rb  <- has("ruby")
        e   <- scripted
        _   <- ZIO.when(py)(created(e, "py-steps", ScriptLanguage.Python,
                 "import time\nfor p in (10, 50, 90):\n    print('progress: %d' % p)\n    time.sleep(0.4)\n"))
        _   <- ZIO.when(rb)(created(e, "rb-steps", ScriptLanguage.Ruby,
                 "[10, 50, 90].each { |p| puts \"progress: #{p}\"; sleep 0.4 }\n"))
        // The time from the first progress event to the last: about 0.8 s when the lines come
        // as they are written, about 0 when they all come at the end.
        spans <- ZIO.foreach(List("py-steps" -> py, "rb-steps" -> rb).filter(_._2).map(_._1)) { name =>
                   for
                     job    <- enqueue(e, request("q", name))
                     _      <- waitForStatus(e, job.id, JobStatus.Succeeded)
                     events <- e.store.timeline(job.id).map(_.filter(_.kind == EventKind.Progress).map(_.at))
                   yield (events.size, events.lastOption.zip(events.headOption).fold(0L)(_ - _))
                 }
      yield assertTrue(spans.forall((n, span) => n == 3 && span >= 500))
    },
    test("a test run over its memory limit says memory_limit, keeps its output and shows the memory used") {
      for
        ok  <- has("python3")
        res <- if !ok then ZIO.succeed(assertCompletes) else
                 for
                   e    <- scripted
                   _    <- e.scripts.create(NewScriptWorker("hog", ScriptLanguage.Python,
                             "import time\nprint('allocating 200 MB')\nx = bytearray(200 * 1024 * 1024)\ntime.sleep(5)\n",
                             memoryMb = Some(64))).mapError(x => RuntimeException(x.message))
                   r    <- e.scripts.test("hog", ScriptTest()).mapError(x => RuntimeException(x.message))
                 yield assertTrue(
                   !r.ok, r.errorCode.contains("memory_limit"), r.output.contains("allocating 200 MB"),
                   r.peakRssBytes > 64L * 1024 * 1024, r.error.exists(_.contains("more than 64 MB"))
                 )
      yield res
    },
    test("stopping a job kills its script") {
      for
        ok  <- has("python3")
        res <- if !ok then ZIO.succeed(assertCompletes) else
                 for
                   e    <- scripted
                   _    <- created(e, "slow", ScriptLanguage.Python, "import time\nprint('started', flush=True)\ntime.sleep(60)\n")
                   job  <- enqueue(e, request("q", "slow"))
                   _    <- waitFor(e, job.id)(_.status == JobStatus.Running)
                   _    <- e.store.timeline(job.id).map(_.exists(_.message == "started"))
                             .filterOrFail(identity)(RuntimeException("not started"))
                             .retry(Schedule.spaced(50.millis) && Schedule.recurs(100))
                   t0   <- Clock.instant
                   _    <- e.jobs.stop(job.id).mapError(x => RuntimeException(x.message))
                   end  <- waitFor(e, job.id)(_.status.isFinished)
                   t1   <- Clock.instant
                 yield assertTrue(end.status == JobStatus.Stopped, t1.toEpochMilli - t0.toEpochMilli < 5000)
      yield res
    },
    test("many jobs at once: spread over time, keys from a field, enqueued once") {
      for
        e     <- engine(Setup(List(queue("q", 2)), List(JobHandler("noop", _ => ZIO.unit)), Nil))
        rows   = (1 to 50).toList.map(i => Map("email" -> s"u$i@x.io", "app" -> s"a${i % 3}"))
        start <- Clock.currentTime(java.util.concurrent.TimeUnit.MILLISECONDS)
        first <- e.jobs.enqueueMany(BulkEnqueue("q", "noop", rows, Some("app"), runAt = Some(start + 3600000),
                   spreadSeconds = Some(490), idempotencyPrefix = Some("dec"))).mapError(x => RuntimeException(x.message))
        again <- e.jobs.enqueueMany(BulkEnqueue("q", "noop", rows, Some("app"), runAt = Some(start + 3600000),
                   spreadSeconds = Some(490), idempotencyPrefix = Some("dec"))).mapError(x => RuntimeException(x.message))
        jobs  <- e.store.list(Some("q"), None, 1000)
        noQ   <- e.jobs.enqueueMany(BulkEnqueue("nope", "noop", rows)).either
        noH   <- e.jobs.enqueueMany(BulkEnqueue("q", "nope", rows)).either
        none  <- e.store.list(Some("q"), None, 1000)
      yield assertTrue(
        first.enqueued == 50, first.existing == 0, again.enqueued == 0, again.existing == 50,
        jobs.size == 50, jobs.forall(_.status == JobStatus.Scheduled),
        jobs.map(_.key).toSet == Set(Some("a0"), Some("a1"), Some("a2")),
        first.lastRunAt.zip(first.firstRunAt).exists((l, f) => l - f == 490000),
        noQ.isLeft, noH.isLeft, none.size == 50
      )
    }
  ) @@ TestKit.aspects @@ TestAspect.sequential
