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
  ).provide(Server.defaultWith(_.onAnyOpenPort), Client.default, Scope.default) @@ TestKit.aspects
