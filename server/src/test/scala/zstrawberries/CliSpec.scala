// The command line tool against a real HTTP server on a free port.
package zstrawberries

import zio.*
import zio.http.*
import zio.test.*
import zstrawberries.TestKit.*
import zstrawberries.api.ApiRoutes
import zstrawberries.cli.Cli
import zstrawberries.engine.*
import zstrawberries.model.*

object CliSpec extends ZIOSpecDefault:
  val setup = Setup(List(queue("q")), List(JobHandler("wait", _ => ZIO.never)), Nil)

  /** Runs one command; returns its exit code and what it printed (out and err). */
  def cli(url: String, args: String*) =
    for
      before <- TestConsole.output.zip(TestConsole.outputErr)
      code   <- Cli.run(args.toList, url)
      out    <- TestConsole.output.map(_.drop(before._1.size).mkString)
      err    <- TestConsole.outputErr.map(_.drop(before._2.size).mkString)
    yield (code, out + err)

  def spec = suite("command line")(
    test("enqueue, list, refuse to delete a running job, stop it, and reject bad input") {
      for
        engine <- TestKit.engine(setup)
        port   <- Server.install(ApiRoutes.routes(engine))
        url     = s"http://localhost:$port"
        added  <- cli(url, "enqueue", "q", "wait", "user=42")
        id      = added._2.takeWhile(_ != ' ')
        _      <- waitForStatus(engine, id, JobStatus.Running)
        listed <- cli(url, "jobs", "--status", "Running")
        delete <- cli(url, "delete", id.take(6))
        stop   <- cli(url, "stop", id.take(6))
        bad    <- cli(url, "frobnicate")
        pair   <- cli(url, "enqueue", "q", "wait", "not-a-pair")
      yield assertTrue(
        added._1 == 0,
        listed._2.contains(id.take(8)),
        listed._2.contains("Running"),
        delete._1 == 1,
        delete._2.contains("409"),
        stop._1 == 0,
        stop._2.contains("Stopped"),
        bad._1 == 2,
        pair._1 == 2
      )
    }
,
    test("enqueue with priority, a unique key and limits; filter by priority; kill") {
      for
        engine <- TestKit.engine(setup)
        port   <- Server.install(ApiRoutes.routes(engine))
        url     = s"http://localhost:$port"
        first  <- cli(url, "enqueue", "q", "wait", "user=7", "--priority", "high",
                    "--unique-fields", "user", "--max-runtime", "600", "--stuck-after", "60")
        id      = first._2.takeWhile(_ != ' ')
        dup    <- cli(url, "enqueue", "q", "wait", "user=7", "--unique-fields", "user")
        same   <- cli(url, "enqueue", "q", "wait", "user=7", "--unique-fields", "user",
                    "--on-conflict", "existing")
        both   <- cli(url, "enqueue", "q", "wait", "--unique", "k", "--unique-fields", "user")
        badP   <- cli(url, "enqueue", "q", "wait", "--priority", "urgent")
        _      <- waitForStatus(engine, id, JobStatus.Running)
        sevens <- cli(url, "jobs", "--priority", "7")
        none   <- cli(url, "jobs", "--priority", "0")
        shown  <- cli(url, "job", id.take(8))
        killed <- cli(url, "kill", id.take(8))
        job    <- engine.store.get(id)
      yield assertTrue(
        first._1 == 0,
        dup._1 == 1, dup._2.contains("409"), dup._2.contains(id),
        same._1 == 0, same._2.startsWith(id),
        both._1 != 0, badP._1 != 0,
        sevens._2.contains(id.take(8)), !none._2.contains(id.take(8)),
        shown._2.contains("7 (high)"), shown._2.contains("""wait:{"user":"7"}"""),
        killed._1 == 0,
        job.exists(j => j.status == JobStatus.Failed && j.errorCode.contains("killed") &&
          j.priority == 7 && j.maxRuntimeSeconds.contains(600L) &&
          j.stuckAfterSeconds.contains(60L))
      )
    },
    test("a command with missing arguments shows its own usage; a typo in a filter is an error") {
      for
        engine  <- TestKit.engine(setup)
        port    <- Server.install(ApiRoutes.routes(engine))
        url      = s"http://localhost:$port"
        short   <- cli(url, "enqueue", "q")
        status  <- cli(url, "jobs", "--status", "Bogus")
        queue   <- cli(url, "top", "--queue", "nope")
        listed  <- cli(url, "jobs")
      yield assertTrue(
        short._1 == 2,
        short._2.startsWith("enqueue: missing or extra arguments; usage:\n  enqueue QUEUE HANDLER"),
        !short._2.contains("Organization and projects"), // not the whole help
        status._1 == 1, status._2.contains("400: unknown status 'Bogus'"),
        queue._1 == 1, queue._2.contains("404: no queue named 'nope'"),
        listed._1 == 0
      )
    },
    test("replay a job, with an edited payload from a file, show, list, promote and calls") {
      val pay = JobHandler("pay", ctx =>
        ctx.http("charge")(ctx.tools.http.post("http://pay", ctx.paramOr("amount", "1")))(_ =>
          ZIO.unit) *> ZIO.when(ctx.paramOr("fail", "") == "yes")(ctx.fail("declined", "no")).unit)
      for
        engine <- TestKit.engine(Setup(List(queue("q")), List(pay), Nil))
        port   <- Server.install(ApiRoutes.routes(engine))
        url     = s"http://localhost:$port"
        job    <- enqueue(engine, request("q", "pay", "amount" -> "5", "fail" -> "yes"))
        _      <- waitForStatus(engine, job.id, JobStatus.Failed)
        same   <- cli(url, "replay", job.id.take(8))
        file   <- ZIO.attempt(java.nio.file.Files.createTempFile("zs-payload", ".json"))
        _      <- ZIO.attempt(java.nio.file.Files.writeString(file, "{\"amount\": 6}"))
        edited <- cli(url, "replay", job.id.take(8), "--payload", file.toString)
        _      <- ZIO.attempt(java.nio.file.Files.writeString(file, "{\"amount\": \"5\"}"))
        good   <- cli(url, "replay", job.id.take(8), "--payload", file.toString, "--json")
        r      <- ZIO.fromEither(zio.json.DecoderOps(good._2).fromJson[Rehearsal])
                    .mapError(RuntimeException(_))
        shown  <- cli(url, "replay", "show", job.id.take(8), r.id)
        listed <- cli(url, "replays", job.id.take(8))
        calls  <- cli(url, "calls", job.id.take(8))
        moved  <- cli(url, "replay", "promote", job.id.take(8), r.id)
        done   <- waitForStatus(engine, job.id, JobStatus.Succeeded)
        notes  <- Cli.console("replay x --payload f.json", url, None)
      yield assertTrue(
        same._1 == 0, same._2.contains("declined"), same._2.contains("recorded #1"),
        edited._2.contains("BLOCKED"), edited._2.contains("edited: amount"),
        edited._2.contains("recorded 5 (recorded #1)"),
        r.status == RehearsalStatus.Succeeded, shown._2.contains("replay promote"),
        listed._2.split("\n").length == 4, calls._2.contains("http POST http://pay"),
        moved._1 == 0, done.payload == Map("amount" -> "5"), notes.exitCode == 2)
    },
    test("the job view: '-' without progress, kept side effects, saved steps in number order") {
      val job = Job("j1", "q", "h", Map.empty, None, JobStatus.Interrupted, 1, 0, None, None, None, None, None, 1, 1,
        checkpoints = Map("step:row 10" -> "10", "step:row 2" -> "2", "step:row 1" -> "1"))
      val effect = SideEffect("j1", 1, "sql", "insert", 1, 2, true, None, UndoStatus.Pending)
      val text = zstrawberries.cli.View.job(JobDetails(job, Nil, List(effect), Nil))
      assertTrue(
        !text.linesIterator.exists(_.startsWith("progress")), // none reported: the line is left out
        text.contains("kept"),
        !text.contains("Pending"),
        text.indexOf("row 1 ") < text.indexOf("row 2 "),
        text.indexOf("row 2 ") < text.indexOf("row 10"),
        zstrawberries.cli.View.published(PublishResponse("t", Nil)).contains("no subscribers")
      )
    }
    ,
    test("circuits: list, force open, show, reset, remove own settings, and bad usage") {
      for
        engine <- TestKit.engine(setup)
        port   <- Server.install(ApiRoutes.routes(engine))
        url     = s"http://localhost:$port"
        empty  <- cli(url, "circuits")
        opened <- cli(url, "circuit", "open", "api.stripe.com")
        listed <- cli(url, "circuits")
        shown  <- cli(url, "circuit", "api.stripe.com")
        reset  <- cli(url, "circuit", "reset", "api.stripe.com")
        nohost <- cli(url, "circuit", "settings", "--host", "api.stripe.com", "--remove")
        bad    <- cli(url, "circuit", "open")
        json   <- cli(url, "circuits", "--json")
      yield assertTrue(
        empty._1 == 0, empty._2.contains("No circuits yet"),
        opened._1 == 0, opened._2.contains("OPEN (forced)"),
        listed._2.contains("api.stripe.com"), listed._2.contains("OPEN"),
        shown._2.contains("settings (project defaults)"),
        reset._1 == 0, reset._2.contains("closed since"),
        nohost._1 == 1, nohost._2.contains("no settings of its own"),
        bad._1 == 2, json._2.contains("\"defaults\""))
    }
    ,
    test("schema: list, show, mode, export, import with --enforce, history") {
      for
        engine <- SchemaEngineSpec.learned()
        port   <- Server.install(ApiRoutes.routes(engine) ++
                    zstrawberries.schemas.SchemaRoutes.routes(engine))
        url     = s"http://localhost:$port"
        list   <- cli(url, "schema")
        show   <- cli(url, "schema", "show", "send_email")
        mode   <- cli(url, "schema", "mode", "send_email", "enforce")
        wrong  <- cli(url, "schema", "mode", "send_email", "strict")
        out    <- cli(url, "schema", "export", "send_email")
        file   <- ZIO.attempt(java.nio.file.Files.createTempFile("zs-schema", ".json"))
        _      <- ZIO.attempt(java.nio.file.Files.writeString(file,
                    """{"type":"object","required":["to"],""" +
                      """"properties":{"to":{"type":"string"}}}"""))
        in     <- cli(url, "schema", "import", "send_email", file.toString, "--enforce")
        hist   <- cli(url, "schema", "history", "send_email")
        view   <- engine.schemas.view("send_email")
      yield assertTrue(
        list._1 == 0, list._2.contains("send_email"), list._2.contains("v1"),
        show._1 == 0, show._2.contains("count"), show._2.contains("Learned"),
        mode._1 == 0, mode._2.contains("Enforce"), wrong._1 == 2,
        out._1 == 0, out._2.contains("2020-12"),
        in._1 == 0, in._2.contains("imported as version 2"), in._2.contains("mode Enforce"),
        hist._2.contains("v2"), hist._2.contains("- count"),
        view.enforcing, view.pinned)
    }
  ).provide(Server.defaultWith(_.onAnyOpenPort), Client.default, Scope.default) @@ TestKit.aspects
