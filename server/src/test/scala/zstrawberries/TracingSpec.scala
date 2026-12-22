// OpenTelemetry tracing, checked with an in-memory exporter: the span tree of a job
// (enqueue -> job -> wait, attempts -> side effects and steps), joining the caller's trace
// from a traceparent field or from the HTTP request's span, the trace context handed to
// outside calls (webhooks), HTTP server spans, retries, and nothing at all when it is off.
package zstrawberries

import scala.jdk.CollectionConverters.*
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.api.trace.{SpanKind, StatusCode}
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator
import io.opentelemetry.context.propagation.ContextPropagators
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.resources.Resource
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.data.SpanData
import io.opentelemetry.sdk.trace.`export`.SimpleSpanProcessor
import zio.*
import zio.http.*
import zio.metrics.{Metric, MetricKeyType}
import zio.test.*
import zstrawberries.engine.*
import zstrawberries.model.*
import zstrawberries.store.InMemoryStore
import zstrawberries.telemetry.{HttpTracing, Telemetry, ZioMetricsProducer}

object TracingSpec extends ZIOSpecDefault:
  val callerTrace = "4bf92f3577b34da6a3ce929d0e0e4736"
  val callerSpan  = "00f067aa0ba902b7"
  val traceparent = s"00-$callerTrace-$callerSpan-01"

  def tracing: (Telemetry, InMemorySpanExporter) =
    val exporter = InMemorySpanExporter.create()
    val provider =
      SdkTracerProvider.builder().addSpanProcessor(SimpleSpanProcessor.create(exporter)).build()
    val sdk = OpenTelemetrySdk.builder().setTracerProvider(provider)
      .setPropagators(ContextPropagators.create(W3CTraceContextPropagator.getInstance())).build()
    (Telemetry(sdk, enabled = true, () => sdk.close()), exporter)

  def engine(setup: Setup, telemetry: Telemetry): ZIO[Scope, Throwable, Engine] =
    for
      calls <- Ref.make(Vector.empty[String])
      name  <- Random.nextUUID
      db    <- AppDb.make(s"test-$name")
      store <- InMemoryStore.make()
      tools = Tools(FakeHttp(calls), db, "http://fake", telemetry = telemetry)
      eng <- Engine.make(setup).provideSome[Scope](ZLayer.succeed(store), ZLayer.succeed(tools))
    yield eng

  def spans(exporter: InMemorySpanExporter): List[SpanData] =
    exporter.getFinishedSpanItems.asScala.toList

  // The job span ends just after the job's final status is stored: wait for it.
  def awaitSpan(exporter: InMemorySpanExporter, name: String): Task[SpanData] =
    ZIO.attempt(spans(exporter).find(_.getName == name).get)
      .retry(Schedule.spaced(10.millis) && Schedule.recurs(500))

  def named(all: List[SpanData], name: String): SpanData = all.find(_.getName == name).get
  def attr(s: SpanData, key: String): String = s.getAttributes.get(AttributeKey.stringKey(key))

  def chargeSetup(seen: Ref[Map[String, String]]): Setup =
    Setup(
      List(TestKit.queue("payments").copy(maxAttempts = 3, backoffMillis = 1)),
      List(
        JobHandler(
          "charge",
          ctx =>
            for
              n <- ctx.attempt
              _ <- ZIO.when(n == 1)(ZIO.fail(RuntimeException("card network down")))
              _ <-
                ctx.http("charge card")(Telemetry.outgoingHeaders.flatMap(seen.set))(_ => ZIO.unit)
              _ <- ctx.step("receipt")(ZIO.succeed("r-1"))
            yield ()
        )
      ),
      Nil
    )

  def spec = suite("tracing")(
    test("a replay is its own span, tagged zs.replay, as are its side effects") {
      val (telemetry, exporter) = tracing
      val pay = JobHandler("charge", ctx =>
        ctx.http("charge card")(ctx.tools.http.post("http://pay", "1"))(_ => ZIO.unit).unit)
      for
        e     <- engine(Setup(List(TestKit.queue("payments")), List(pay), Nil), telemetry)
        job   <- e.jobs.enqueue(TestKit.request("payments", "charge"))
                   .mapError(err => RuntimeException(err.message))
        _     <- TestKit.waitForStatus(e, job.id, JobStatus.Succeeded)
        _     <- ZIO.succeed(exporter.reset())
        r     <- e.rehearsals.run(job.id, RehearsalRequest(), "t")
                   .mapError(err => RuntimeException(err.message))
        all    = spans(exporter)
        replay = named(all, "replay charge")
        http   = named(all, "http charge card")
        flag   = AttributeKey.booleanKey("zs.replay")
      yield assertTrue(
        r.status == RehearsalStatus.Succeeded,
        replay.getAttributes.get(flag) == true, attr(replay, "zs.job.id") == job.id,
        http.getAttributes.get(flag) == true,
        http.getParentSpanId == replay.getSpanId,
        !all.exists(_.getName.startsWith("job ")))
    },
    test("a job joins the caller's trace: enqueue, job, wait, attempts, side effects and steps") {
      val (telemetry, exporter) = tracing
      for
        seen <- Ref.make(Map.empty[String, String])
        e    <- engine(chargeSetup(seen), telemetry)
        job <- e.jobs.enqueue(TestKit.request("payments", "charge").copy(traceparent =
          Some(traceparent)
        ))
          .mapError(err => RuntimeException(err.message))
        _ <- TestKit.waitForStatus(e, job.id, JobStatus.Succeeded)
        _ <- awaitSpan(exporter, "job charge")
        all  = spans(exporter)
        enq  = named(all, "enqueue payments")
        run  = named(all, "job charge")
        wait = named(all, "wait")
        a1   = named(all, "attempt 1")
        a2   = named(all, "attempt 2")
        http = named(all, "http charge card")
        step = named(all, "step receipt")
        out <- seen.get
      yield assertTrue(
        all.forall(_.getTraceId == callerTrace),
        enq.getParentSpanId == callerSpan,
        enq.getKind == SpanKind.PRODUCER,
        run.getParentSpanId == enq.getSpanId,
        run.getKind == SpanKind.CONSUMER,
        wait.getParentSpanId == run.getSpanId,
        a1.getParentSpanId == run.getSpanId,
        a2.getParentSpanId == run.getSpanId,
        a1.getStatus.getStatusCode == StatusCode.ERROR,
        a2.getStatus.getStatusCode != StatusCode.ERROR,
        http.getParentSpanId == a2.getSpanId,
        http.getKind == SpanKind.CLIENT,
        step.getParentSpanId == a2.getSpanId,
        attr(run, "zs.job.status") == "Succeeded",
        attr(run, "zs.job.id") == job.id,
        run.getStatus.getStatusCode != StatusCode.ERROR,
        job.trace.exists(_.contains(enq.getSpanId)),
        // The webhook/HTTP call gets the side effect span as its parent.
        out.get("traceparent").contains(s"00-$callerTrace-${http.getSpanId}-01")
      )
    },
    test("without a traceparent field, the enqueue is a child of the current (HTTP server) span") {
      val (telemetry, exporter) = tracing
      for
        seen <- Ref.make(Map.empty[String, String])
        e    <- engine(chargeSetup(seen), telemetry)
        parent = Telemetry.parse(traceparent)
        job <- telemetry.span("POST /jobs", SpanKind.SERVER, parent)(
          e.jobs.enqueue(TestKit.request("payments", "charge"))
        ).mapError(err => RuntimeException(err.message))
        _ <- TestKit.waitForStatus(e, job.id, JobStatus.Succeeded)
        _ <- awaitSpan(exporter, "job charge")
        all = spans(exporter)
      yield assertTrue(
        named(all, "enqueue payments").getParentSpanId == named(all, "POST /jobs").getSpanId,
        named(all, "POST /jobs").getParentSpanId == callerSpan,
        named(all, "job charge").getTraceId == callerTrace
      )
    },
    test("a failed job's span is an error with its status; a stopped one is not an error") {
      val (telemetry, exporter) = tracing
      val setup = Setup(
        List(TestKit.queue("q")),
        List(
          JobHandler("broken", _ => ZIO.fail(RuntimeException("no such customer"))),
          JobHandler("slow", ctx => ctx.http("reserve")(ZIO.unit)(_ => ZIO.unit) *> ZIO.never)
        ),
        Nil
      )
      for
        e      <- engine(setup, telemetry)
        bad    <- TestKit.enqueue(e, TestKit.request("q", "broken"))
        _      <- TestKit.waitForStatus(e, bad.id, JobStatus.Failed)
        failed <- awaitSpan(exporter, "job broken")
        slow   <- TestKit.enqueue(e, TestKit.request("q", "slow"))
        _      <- TestKit.waitForStatus(e, slow.id, JobStatus.Running)
        _ <- ZIO.sleep(50.millis) *> e.jobs.stop(slow.id).mapError(err =>
          RuntimeException(err.message)
        )
        _       <- TestKit.waitForStatus(e, slow.id, JobStatus.Stopped)
        stopped <- awaitSpan(exporter, "job slow")
        all = spans(exporter)
      yield assertTrue(
        failed.getStatus.getStatusCode == StatusCode.ERROR,
        attr(failed, "zs.job.status") == "Failed",
        attr(stopped, "zs.job.status") == "Stopped",
        stopped.getStatus.getStatusCode != StatusCode.ERROR,
        all.exists(s => s.getName == "undo http reserve" && s.getTraceId == stopped.getTraceId)
      )
    },
    test("HTTP server spans join the incoming traceparent, with a low-cardinality name") {
      val (telemetry, exporter) = tracing
      val routes = Routes(
        Method.GET / "jobs" / string("id") -> handler { (_: String, _: Request) =>
          Telemetry.currentTraceparent.map(tp => Response.text(tp.getOrElse("none")))
        },
        Method.GET / "livez" -> handler(Response.text("ok"))
      )
      val traced = HttpTracing.trace(telemetry)(routes)
      val url    = URL.decode("/jobs/0f8e3c2a-1b2c-4d5e-8f90-123456789abc").toOption.get
      for
        resp <- ZIO.scoped(traced.runZIO(Request.get(url).addHeader("traceparent", traceparent)))
        body <- resp.body.asString
        _    <- ZIO.scoped(traced.runZIO(Request.get(URL.decode("/livez").toOption.get)))
        all    = spans(exporter)
        server = named(all, "GET /jobs/{id}")
      yield assertTrue(
        all.size == 1,
        server.getKind == SpanKind.SERVER,
        server.getParentSpanId == callerSpan,
        server.getTraceId == callerTrace,
        body == s"00-$callerTrace-${server.getSpanId}-01",
        server.getAttributes.get(AttributeKey.longKey("http.response.status_code")) == 200L
      )
    },
    test("tracing off: no spans, no trace on the job, no headers on outside calls") {
      for
        seen <- Ref.make(Map("x" -> "y"))
        e    <- engine(chargeSetup(seen), Telemetry.off)
        job <- TestKit.enqueue(
          e,
          TestKit.request("payments", "charge").copy(traceparent = Some(traceparent))
        )
        done <- TestKit.waitForStatus(e, job.id, JobStatus.Succeeded)
        out  <- seen.get
      yield assertTrue(
        job.trace.isEmpty,
        done.trace.isEmpty,
        out.isEmpty,
        Telemetry.fromEnv("test", "single", Map.empty).enabled == false,
        Telemetry.fromEnv(
          "test",
          "single",
          Map("ZSTRAWBERRIES_OTEL" -> "on", "OTEL_SDK_DISABLED" -> "true")
        )
          .enabled == false
      )
    },
    test("traceparent parsing: valid ones become parents, junk is ignored") {
      assertTrue(
        Telemetry.parse(traceparent).flatMap(Telemetry.traceparent).contains(traceparent),
        Telemetry.parse("garbage").isEmpty,
        Telemetry.parse(s"00-${"0" * 32}-$callerSpan-01").isEmpty
      )
    },
    test("ZIO metrics are exported with their labels: counters, gauges and histograms") {
      val counter = Metric.counter("zs_test_exported_total").tagged("queue", "emails")
      val histogram =
        Metric.histogram("zs_test_exported_ms", MetricKeyType.Histogram.Boundaries.linear(0, 10, 5))
      for
        _ <- counter.incrementBy(3)
        _ <- ZIO.foreachDiscard(List(1.0, 15.0, 99.0))(v => histogram.update(v))
        data   = ZioMetricsProducer().produce(Resource.empty()).asScala.toList
        c      = data.find(_.getName == "zs_test_exported_total").get
        h      = data.find(_.getName == "zs_test_exported_ms").get
        cPoint = c.getDoubleSumData.getPoints.asScala.head
        hPoint = h.getHistogramData.getPoints.asScala.head
      yield assertTrue(
        cPoint.getValue == 3.0,
        cPoint.getAttributes.get(AttributeKey.stringKey("queue")) == "emails",
        hPoint.getCount == 3L,
        hPoint.getCounts.asScala.map(_.longValue).sum == 3L,
        hPoint.getSum == 115.0,
        hPoint.getCounts.size == hPoint.getBoundaries.size + 1
      )
    }
  ) @@ TestKit.aspects @@ TestAspect.sequential
