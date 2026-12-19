// The current values of all ZIO metrics, for the OTLP export (zstrawberries.telemetry).
// ZIO offers its snapshot only inside its own packages (the metrics connectors read it the
// same way), so this one-call bridge has to live in package zio.metrics.
package zio.metrics

import zio.Unsafe

object MetricsSnapshot:
  def all(): Set[MetricPair.Untyped] = Unsafe.unsafe(implicit u => MetricClient.snapshot())
