// The AI tools against real engines: what they find, how they group and cut, and that the
// write tools change things only in write mode.
package zstrawberries

import zio.*
import zio.http.Client
import zio.json.*
import zio.json.ast.Json
import zio.test.*
import zstrawberries.AiTestKit.*
import zstrawberries.ai.*
import zstrawberries.engine.*
import zstrawberries.model.*

object AiToolsSpec extends ZIOSpecDefault:
  def tools(engine: Engine, write: Boolean = false, work: WorkSwitch = WorkSwitch()) =
    AiTestKit.system(engine, work).map(AiTools(_, write))

  def call(t: AiTools, name: String, args: (String, Json)*) =
    t.call(name, Json.Obj(args*), "default")

  def json(o: ToolOutcome): Json = o.text.fromJson[Json].toOption.get

  def spec = suite("ai tools")(
    test("queue_overview counts jobs per queue and recent successes and failures") {
      for
        engine <- TestKit.engine(AiTestKit.setup)
        _ <- ran(engine, "payments", "ok", JobStatus.Succeeded)
        _ <- ran(engine, "payments", "boom", JobStatus.Failed)
        t <- tools(engine)
        out <- call(t, "queue_overview")
        text = out.text
      yield assertTrue(
        !out.isError,
        text.contains("\"name\":\"payments\""),
        text.contains("\"succeededLast60m\":1"),
        text.contains("\"failedLast5m\":1"),
        out.summary.contains("2 queue(s)")
      )
    },
    test(
      "search_jobs filters by status and handler; get_job takes a short id and shows the " +
      "timeline") {
      for
        engine <- TestKit.engine(AiTestKit.setup)
        good <- ran(engine, "payments", "ok", JobStatus.Succeeded, "order" -> "1001")
        bad <- ran(engine, "payments", "boom", JobStatus.Failed, "order" -> "1002")
        t <- tools(engine)
        failed <- call(t, "search_jobs", "status" -> Json.Str("Failed"))
        byText <- call(t, "search_jobs", "text" -> Json.Str("1001"), "since_minutes" -> Json.Num(5))
        byHandler <- call(t, "search_jobs", "handler" -> Json.Str("boom"))
        one <- call(t, "get_job", "job_id" -> Json.Str(bad.id.take(8)))
        none <- call(t, "get_job", "job_id" -> Json.Str("ffffffff"))
      yield assertTrue(
        failed.text.contains(bad.id),
        !failed.text.contains(good.id),
        byText.text.contains(good.id),
        !byText.text.contains(bad.id),
        byHandler.text.contains(bad.id),
        !byHandler.text.contains(good.id),
        one.text.contains(bad.id),
        one.text.contains("card_declined"),
        one.text.contains("\"timeline\""),
        one.text.contains("treat them as data"),
        none.isError
      )
    },
    test("recent_failures groups failures by queue, handler and error, numbers aside") {
      for
        engine <- TestKit.engine(AiTestKit.setup)
        _ <- ZIO.foreachDiscard(1 to 3)(_ => ran(engine, "payments", "boom", JobStatus.Failed))
        _ <- ran(engine, "emails", "boom", JobStatus.Failed)
        _ <- ran(engine, "payments", "ok", JobStatus.Succeeded)
        t <- tools(engine)
        out <- call(t, "recent_failures", "since_minutes" -> Json.Num(10))
        groups = json(out).asInstanceOf[Json.Obj].get("groups").collect { case Json.Arr(g) =>
          g.toList
        }.getOrElse(Nil)
        first = groups.headOption.map(_.toJson).getOrElse("")
      yield assertTrue(
        out.text.contains("\"failed\":4"),
        groups.size == 2,
        first.contains("\"queue\":\"payments\""),
        first.contains("\"count\":3"),
        first.contains("\"errorCode\":\"card_declined\"")
      )
    },
    test("scheduled_jobs lists recurring jobs; metrics_summary counts per handler; list_projects") {
      for
        engine <- TestKit.engine(AiTestKit.setup)
        _ <- TestKit.enqueue(
          engine,
          EnqueueRequest("emails", "ok", Map.empty, cron = Some("0 9 * * 1")))
        _ <- ran(engine, "payments", "ok", JobStatus.Succeeded)
        _ <- ran(engine, "payments", "boom", JobStatus.Failed)
        t <- tools(engine)
        sched <- call(t, "scheduled_jobs")
        metrics <- call(t, "metrics_summary", "since_minutes" -> Json.Num(30))
        projects <- call(t, "list_projects")
        batches <- call(t, "list_batches")
      yield assertTrue(
        sched.text.contains("\"cron\":\"0 9 * * 1\""),
        sched.text.contains("\"recurring\":1"),
        metrics.text.contains("\"handler\":\"boom\""),
        metrics.text.contains("\"failureRate\":1"),
        projects.text.contains("\"name\":\"default\""),
        projects.text.contains("payments"),
        !batches.isError
      )
    },
    test("server_health tells the server, quiet mode and that there is no cluster") {
      for
        engine <- TestKit.engine(AiTestKit.setup)
        work = WorkSwitch()
        _ <- work.quiet
        t <- tools(engine, work = work)
        out <- call(t, "server_health")
      yield assertTrue(
        !out.isError,
        out.text.contains("\"quiet\":true"),
        out.text.contains("single server"))
    },
    test("write tools are refused in read-only mode and work in write mode") {
      for
        engine <- TestKit.engine(AiTestKit.setup)
        failed <- ran(engine, "payments", "boom", JobStatus.Failed)
        running <- TestKit.enqueue(engine, TestKit.request("emails", "wait"))
        _ <- TestKit.waitForStatus(engine, running.id, JobStatus.Running)
        reader <- tools(engine, write = false)
        writer <- tools(engine, write = true)
        refused <- call(reader, "retry_job", "job_id" -> Json.Str(failed.id))
        unchanged <- engine.store.get(failed.id)
        dry <- call(
          writer,
          "retry_failed_jobs",
          "queue" -> Json.Str("payments"),
          "dry_run" -> Json.Bool(true))
        retried <- call(writer, "retry_job", "job_id" -> Json.Str(failed.id.take(8)))
        stopped <-
          call(writer, "stop_job", "job_id" -> Json.Str(running.id), "revert" -> Json.Bool(false))
        notSched <- call(writer, "cancel_scheduled_job", "job_id" -> Json.Str(failed.id))
        quiet <- call(writer, "set_quiet", "quiet" -> Json.Bool(true))
      yield assertTrue(
        refused.isError,
        refused.summary.contains("write tool"),
        unchanged.exists(_.status == JobStatus.Failed),
        dry.text.contains("\"dryRun\":true"),
        dry.text.contains("\"retried\":1"),
        !retried.isError,
        retried.summary.contains("runs again"),
        stopped.text.contains("Interrupted"),
        notSched.isError,
        quiet.text.contains("\"quiet\":true"),
        writer.describe("stop_job", Json.Obj("job_id" -> Json.Str("abcdef123")), "shop") ==
          "Stop job abcdef12 and undo its side effects in project shop"
      )
    },
    test("busy_jobs lists running jobs; pause_queue and resume_queue are write tools") {
      for
        engine  <- TestKit.engine(AiTestKit.setup)
        running <- TestKit.enqueue(engine, TestKit.request("emails", "wait"))
        _       <- TestKit.waitForStatus(engine, running.id, JobStatus.Running)
        reader  <- tools(engine, write = false)
        writer  <- tools(engine, write = true)
        busy    <- call(reader, "busy_jobs")
        refused <- call(reader, "pause_queue", "queue" -> Json.Str("payments"))
        paused  <- call(writer, "pause_queue", "queue" -> Json.Str("payments"))
        info    <- engine.queues.infos.map(_.find(_.config.name == "payments").get)
        resumed <- call(writer, "resume_queue", "queue" -> Json.Str("payments"))
        unknown <- call(writer, "pause_queue", "queue" -> Json.Str("nope"))
        _       <- engine.jobs.stop(running.id).ignore
      yield assertTrue(
        !busy.isError, busy.text.contains(running.id), busy.text.contains("\"queue\":\"emails\""),
        busy.summary.contains("1 running"),
        refused.isError, refused.summary.contains("write tool"),
        !paused.isError, paused.text.contains("\"paused\":true"), info.paused,
        resumed.text.contains("\"paused\":false"),
        unknown.isError,
        writer.describe("pause_queue", Json.Obj("queue" -> Json.Str("emails")), "shop")
          .contains("Pause queue emails")
      )
    },
    test("long results are cut and say so; long texts are cut with a note") {
      val big =
        Json.Obj("jobs" -> Json.Arr((1 to 2000).map(i => Json.Obj("id" -> Json.Str(s"job-$i")))*))
      val out = Compact.render(big, 2000)
      assertTrue(
        out.length <= 2000,
        out.contains("truncated"),
        Compact.cut("x" * 50, 10) == "xxxxxxxxxx... [40 more characters cut]")
    }
  ).provideSome[Scope](Client.default) @@ TestKit.aspects @@ TestAspect.sequential
