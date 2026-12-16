// Tracing and metrics export with the official OpenTelemetry Java SDK (docs/tracing.md).
//
// Off unless ZSTRAWBERRIES_OTEL=on. Then the SDK is configured from the standard OTEL_*
// variables (OTEL_EXPORTER_OTLP_ENDPOINT, OTEL_EXPORTER_OTLP_PROTOCOL grpc or http/protobuf,
// OTEL_EXPORTER_OTLP_HEADERS, OTEL_TRACES_SAMPLER, OTEL_RESOURCE_ATTRIBUTES, ...). When off,
// every helper here is one check of `enabled`, so tracing costs next to nothing.
//
// The span of the code running now is kept in a FiberRef (`Telemetry.current`), so it
// follows ZIO fibers: a handler's HTTP call knows the side effect span it runs in, and the
// enqueue in an HTTP request knows the request's server span.
package zstrawberries.telemetry

import java.util.concurrent.TimeUnit
import io.opentelemetry.api.OpenTelemetry
import io.opentelemetry.api.common.{AttributeKey, Attributes}
import io.opentelemetry.api.trace.{Span, SpanKind, StatusCode}
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator
import io.opentelemetry.context.Context
import io.opentelemetry.context.propagation.{TextMapGetter, TextMapPropagator, TextMapSetter}
import io.opentelemetry.sdk.autoconfigure.AutoConfiguredOpenTelemetrySdk
import io.opentelemetry.sdk.resources.Resource
import scala.jdk.CollectionConverters.*
import zio.*

final class Telemetry(val otel: OpenTelemetry, val enabled: Boolean, close: () => Unit = () => ()):
  import Telemetry.*

  private val tracer = otel.getTracer("z-strawberries")

  /** The propagators from OTEL_PROPAGATORS (W3C trace context and baggage by default). */
  def propagator: TextMapPropagator = otel.getPropagators.getTextMapPropagator

  /** Flushes and stops the exporters. */
  def shutdown: UIO[Unit] = ZIO.attemptBlocking(close()).ignore

  /**
   * Runs `work` in a new span, the child of `parent`, or else of the fiber's current span.
   * The span ends when `work` ends; a failure marks it as an error unless `isError` says no
   * (a stopped job is not an error). `startAt` (epoch millis) starts it in the past.
   */
  def span[R, E, A](
      name: String,
      kind: SpanKind = SpanKind.INTERNAL,
      parent: Option[Context] = None,
      attributes: Attributes = Attributes.empty,
      startAt: Option[Long] = None,
      isError: Cause[E] => Boolean = (c: Cause[E]) => !c.isInterruptedOnly
  )(work: ZIO[R, E, A]): ZIO[R, E, A] =
    if !enabled then work
    else
      current.get.flatMap { ambient =>
        val base = parent.orElse(ambient).getOrElse(Context.root())
        val start = ZIO.succeed {
          val builder = tracer.spanBuilder(name).setParent(base).setSpanKind(kind)
            .setAllAttributes(attributes)
          startAt.foreach(ms => builder.setStartTimestamp(ms, TimeUnit.MILLISECONDS))
          builder.startSpan()
        }
        ZIO.acquireReleaseExitWith(start)((span: Span, exit: Exit[E, A]) =>
          ZIO.succeed(finish(span, exit, isError))
        )(span => current.locally(Some(span.storeInContext(base)))(work))
      }

  /** A span that already happened (from `from` to `to`, epoch millis), under the current one. */
  def record(
      name: String,
      from: Long,
      to: Long,
      attributes: Attributes = Attributes.empty
  ): UIO[Unit] =
    if !enabled then ZIO.unit
    else
      current.get.map { ambient =>
        tracer.spanBuilder(name).setParent(ambient.getOrElse(Context.root()))
          .setAllAttributes(attributes).setStartTimestamp(from, TimeUnit.MILLISECONDS)
          .startSpan().end(to max from, TimeUnit.MILLISECONDS)
      }

  /** Sets an attribute on the current span. */
  def annotate(key: String, value: String): UIO[Unit] =
    if !enabled then ZIO.unit else currentSpan.map(_.foreach(_.setAttribute(key, value)))

  def annotate(key: String, value: Long): UIO[Unit] =
    if !enabled then ZIO.unit else currentSpan.map(_.foreach(_.setAttribute(key, value)))

  /** Marks the current span as failed. */
  def markError(message: String): UIO[Unit] =
    if !enabled then ZIO.unit
    else currentSpan.map(_.foreach(_.setStatus(StatusCode.ERROR, message)))

  /** The trace context carried by headers (an incoming request), or None. */
  def extract(headers: String => Option[String], names: Iterable[String]): Option[Context] =
    if !enabled then None
    else
      val getter = new TextMapGetter[Unit]:
        override def keys(carrier: Unit): java.lang.Iterable[String] = names.asJava
        def get(carrier: Unit, key: String): String                  = headers(key).orNull
      val ctx = propagator.extract(Context.root(), (), getter)
      Option.when(Span.fromContext(ctx).getSpanContext.isValid)(ctx)

  private def currentSpan: UIO[Option[Span]] = current.get.map(_.map(Span.fromContext))

object Telemetry:
  /** The span context of the code running now; None when tracing is off or outside a span. */
  val current: FiberRef[Option[Context]] = Unsafe.unsafe(implicit u => FiberRef.unsafe.make(None))

  /** Tracing off: nothing is recorded or exported. */
  val off: Telemetry = Telemetry(OpenTelemetry.noop(), enabled = false)

  private val w3c = W3CTraceContextPropagator.getInstance()

  /** A W3C traceparent ("00-<trace id>-<span id>-<flags>") as a parent context, if valid. */
  def parse(traceparent: String): Option[Context] =
    val getter = new TextMapGetter[String]:
      override def keys(carrier: String): java.lang.Iterable[String] = List("traceparent").asJava
      def get(carrier: String, key: String): String =
        if key == "traceparent" then carrier.trim else null
    val ctx = w3c.extract(Context.root(), traceparent, getter)
    Option.when(Span.fromContext(ctx).getSpanContext.isValid)(ctx)

  /** The W3C traceparent of a context, if it has a valid span. */
  def traceparent(ctx: Context): Option[String] =
    headers(ctx).get("traceparent")

  /** The trace headers (traceparent, tracestate) of a context. */
  def headers(ctx: Context): Map[String, String] =
    val out = scala.collection.mutable.Map.empty[String, String]
    val setter = new TextMapSetter[scala.collection.mutable.Map[String, String]]:
      def set(
          carrier: scala.collection.mutable.Map[String, String],
          key: String,
          value: String
      ): Unit =
        carrier.update(key, value)
    w3c.inject(ctx, out, setter)
    out.toMap

  /** The traceparent of the span running now, to hand to an outside call or a script. */
  def currentTraceparent: UIO[Option[String]] = current.get.map(_.flatMap(traceparent))

  /** Headers for an outgoing HTTP call: the current span's trace context, if any. */
  def outgoingHeaders: UIO[Map[String, String]] = current.get.map(_.fold(Map.empty)(headers))

  def attrs(pairs: (String, Any)*): Attributes =
    val b = Attributes.builder()
    pairs.foreach {
      case (k, v: Int)     => b.put(AttributeKey.longKey(k), v.toLong)
      case (k, v: Long)    => b.put(AttributeKey.longKey(k), v)
      case (k, v: Boolean) => b.put(AttributeKey.booleanKey(k), v)
      case (k, v)          => b.put(AttributeKey.stringKey(k), v.toString)
    }
    b.build()

  private def finish[E, A](span: Span, exit: Exit[E, A], isError: Cause[E] => Boolean): Unit =
    exit match
      case Exit.Failure(cause) =>
        if cause.isInterruptedOnly then span.setAttribute("zs.interrupted", true)
        if isError(cause) then
          span.setStatus(StatusCode.ERROR, describe(cause))
          cause.failureOption.orElse(cause.dieOption).collect { case t: Throwable => t }
            .foreach(t => span.recordException(t))
      case _ => ()
    span.end()

  private def describe[E](cause: Cause[E]): String =
    cause.failureOption.map {
      case t: Throwable => Option(t.getMessage).getOrElse(t.getClass.getSimpleName)
      case other        => other.toString
    }.orElse(cause.dieOption.map(t => Option(t.getMessage).getOrElse(t.toString)))
      .getOrElse("interrupted")

  private def on(env: Map[String, String]): Boolean =
    val asked =
      env.get("ZSTRAWBERRIES_OTEL").map(_.trim.toLowerCase).exists(Set("on", "true", "yes", "1"))
    val disabled = env.get("OTEL_SDK_DISABLED").exists(_.trim.equalsIgnoreCase("true"))
    asked && !disabled

  /**
   * From the environment: off unless ZSTRAWBERRIES_OTEL=on; else the SDK from the OTEL_*
   * variables, with service.name z-strawberries unless set, and the server's version and
   * node as resource attributes. Metrics from /metrics are exported too (OTEL_METRICS_EXPORTER).
   */
  def fromEnv(version: String, node: String, env: Map[String, String] = sys.env): Telemetry =
    if !on(env) then off
    else
      val defaults = Map("otel.service.name" -> "z-strawberries", "otel.logs.exporter" -> "none")
      val sdk = AutoConfiguredOpenTelemetrySdk.builder()
        .addPropertiesSupplier(() => defaults.asJava)
        .addResourceCustomizer((resource, _) =>
          resource.merge(Resource.create(attrs("service.version" -> version, "zs.node" -> node)))
        )
        .addMeterProviderCustomizer((builder, _) =>
          builder.registerMetricProducer(ZioMetricsProducer())
        )
        .disableShutdownHook()
        .build()
        .getOpenTelemetrySdk
      Telemetry(sdk, enabled = true, () => sdk.shutdown().join(10, TimeUnit.SECONDS))
