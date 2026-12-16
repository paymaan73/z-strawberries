// A slow disk must not pile up writes in memory: the write line is bounded, and when it is
// full the API answers 503 with Retry-After to requests that would add jobs.
package zstrawberries

import zio.*
import zio.http.*
import zio.test.*
import zstrawberries.api.{ProjectRoutes, WriteGate}
import zstrawberries.store.BatchWriter

object BackpressureSpec extends ZIOSpecDefault:
  private val ok: ProjectRoutes.Answer = _ => ZIO.succeed(Response.ok)

  private def call(answer: ProjectRoutes.Answer, method: Method, path: String) =
    ZIO.scoped(answer(Request(method = method, url = URL(Path.decode(path))))).provide(Client.default)

  def spec = suite("Back pressure")(
    test("a stalled fsync fills the bounded line; it empties when the disk is back") {
      ZIO.scoped {
        for
          disk   <- Promise.make[Nothing, Unit]
          writer <- BatchWriter.make[Int](maxBatch = 2, maxWait = 1.millis)(_ => disk.await)
          // capacity is 2 * 64 = 128; offer 10 more than fits
          dones  <- ZIO.foreachPar(1 to 138)(i => writer.write(i)).fork
          _      <- ZIO.succeed(writer.pending).repeatUntil(_ == 138).timeoutFail("never filled")(5.seconds)
          full    = writer.full
          _      <- disk.succeed(())
          _      <- dones.join
        yield assertTrue(writer.capacity == 128, full, writer.pending == 0, !writer.full)
      }
    } @@ TestAspect.withLiveClock,
    test("when full, requests that add jobs get 503 with Retry-After; reads and stops pass") {
      val gated = WriteGate.guardWhen(true)(ok)
      for
        enqueue <- call(gated, Method.POST, "/jobs")
        bulk    <- call(gated, Method.POST, "/jobs/bulk")
        publish <- call(gated, Method.POST, "/topics/orders/publish")
        body    <- enqueue.body.asString
        list    <- call(gated, Method.GET, "/jobs")
        stop    <- call(gated, Method.POST, "/jobs/abc/stop")
        free    <- call(WriteGate.guardWhen(false)(ok), Method.POST, "/jobs")
      yield assertTrue(
        enqueue.status == Status.ServiceUnavailable,
        enqueue.rawHeader("Retry-After").contains("1"),
        body.contains("\"message\""),
        bulk.status == Status.ServiceUnavailable,
        publish.status == Status.ServiceUnavailable,
        list.status == Status.Ok,
        stop.status == Status.Ok,
        free.status == Status.Ok
      )
    }
  )
