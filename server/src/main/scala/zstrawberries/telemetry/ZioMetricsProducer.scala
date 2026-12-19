// Exports the server's ZIO metrics (the same as /metrics) over OTLP: at each collection the
// OpenTelemetry SDK asks for the current values of every counter, gauge and histogram, with
// their labels as attributes. Names stay as on /metrics, so dashboards fit both.
package zstrawberries.telemetry

import java.util.concurrent.TimeUnit
import io.opentelemetry.api.common.{AttributeKey, Attributes}
import io.opentelemetry.sdk.common.InstrumentationScopeInfo
import io.opentelemetry.sdk.metrics.data.{
  AggregationTemporality,
  DoublePointData,
  HistogramPointData,
  MetricData
}
import io.opentelemetry.sdk.metrics.`export`.MetricProducer
import io.opentelemetry.sdk.metrics.internal.data.*
import io.opentelemetry.sdk.resources.Resource
import scala.jdk.CollectionConverters.*
import zio.*
import zio.metrics.{MetricKey, MetricPair, MetricState}

final class ZioMetricsProducer extends MetricProducer:
  private val scope = InstrumentationScopeInfo.create("z-strawberries")
  private val start = TimeUnit.MILLISECONDS.toNanos(java.lang.System.currentTimeMillis())

  def produce(resource: Resource): java.util.Collection[MetricData] =
    val now   = TimeUnit.MILLISECONDS.toNanos(java.lang.System.currentTimeMillis())
    val pairs = zio.metrics.MetricsSnapshot.all()
    pairs.toList.groupBy(_.metricKey.name).toList.flatMap((name, all) =>
      ZioMetricsProducer.convert(resource, scope, name, all, start, now)
    ).asJava

object ZioMetricsProducer:
  private[telemetry] def convert(
      resource: Resource,
      scope: InstrumentationScopeInfo,
      name: String,
      pairs: List[MetricPair.Untyped],
      start: Long,
      now: Long
  ): Option[MetricData] =
    def attrs(key: MetricKey[?]): Attributes =
      val b = Attributes.builder()
      key.tags.foreach(t => b.put(AttributeKey.stringKey(t.key), t.value))
      b.build()
    val states = pairs.map(p => (p.metricKey, p.metricState))
    states.headOption.map(_._2) match
      case Some(_: MetricState.Counter) =>
        val points = states.collect { case (k, MetricState.Counter(n)) =>
          ImmutableDoublePointData.create(start, now, attrs(k), n): DoublePointData
        }
        Some(ImmutableMetricData.createDoubleSum(
          resource,
          scope,
          name,
          "",
          "",
          ImmutableSumData.create(true, AggregationTemporality.CUMULATIVE, points.asJava)
        ))
      case Some(_: MetricState.Gauge) =>
        val points = states.collect { case (k, MetricState.Gauge(v)) =>
          ImmutableDoublePointData.create(start, now, attrs(k), v): DoublePointData
        }
        Some(ImmutableMetricData.createDoubleGauge(
          resource,
          scope,
          name,
          "",
          "",
          ImmutableGaugeData.create(points.asJava)
        ))
      case Some(_: MetricState.Histogram) =>
        val points = states.collect { case (k, h: MetricState.Histogram) =>
          histogram(attrs(k), h, start, now)
        }
        Some(ImmutableMetricData.createDoubleHistogram(
          resource,
          scope,
          name,
          "",
          "",
          ImmutableHistogramData.create(AggregationTemporality.CUMULATIVE, points.asJava)
        ))
      case Some(_: MetricState.Frequency) =>
        // A frequency is a counter per value: the value becomes a "bucket" attribute.
        val points = states.collect { case (k, MetricState.Frequency(seen)) =>
          seen.toList.map((value, n) =>
            ImmutableDoublePointData.create(
              start,
              now,
              attrs(k).toBuilder.put("bucket", value).build(),
              n.toDouble
            ): DoublePointData
          )
        }.flatten
        Some(ImmutableMetricData.createDoubleSum(
          resource,
          scope,
          name,
          "",
          "",
          ImmutableSumData.create(true, AggregationTemporality.CUMULATIVE, points.asJava)
        ))
      case _ => None // summaries are not used by the server

  // ZIO keeps cumulative counts per upper bound, the last one being Double.MaxValue;
  // OpenTelemetry wants the finite bounds and one count per bucket (one more than bounds).
  private def histogram(
      a: Attributes,
      h: MetricState.Histogram,
      start: Long,
      now: Long
  ): HistogramPointData =
    val finite     = h.buckets.toList.filter((b, _) => b < Double.MaxValue && !b.isInfinite)
    val bounds     = finite.map(_._1)
    val cumulative = finite.map(_._2)
    val counts = cumulative.zip(0L :: cumulative).map((c, prev) => (c - prev) max 0L) :+
      ((h.count - cumulative.lastOption.getOrElse(0L)) max 0L)
    val (min, max) = if h.count > 0 then (h.min, h.max) else (0.0, 0.0)
    ImmutableHistogramPointData.create(
      start,
      now,
      a,
      h.sum,
      h.count > 0,
      min,
      h.count > 0,
      max,
      bounds.map(Double.box).asJava,
      counts.map(Long.box).asJava
    )
