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
  ).provide(Server.defaultWith(_.onAnyOpenPort), Client.default, Scope.default) @@ TestKit.aspects
