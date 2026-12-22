// A failure reported by the job's own code outside the server: a pull worker's fail call
// (docs/workers.md). Its fields are those of a webhook's failure body, so both reach the
// engine the same way: an attempt that fails with a ReportedFailure.
package zstrawberries.engine

import zio.*
import zstrawberries.model.{EventKind, Job}

/** `errorClass` is the error code retry rules match; the job's error reads
  * "ErrorClass: message". `retry` false: the job fails now, without further attempts.
  * `service`: the upstream the failure belongs to. */
final case class FailureReport(
    errorClass: String,
    message: String,
    backtrace: List[String] = Nil,
    retry: Boolean = true,
    service: Option[String] = None
):
  def text: String = if message.isEmpty then errorClass else s"$errorClass: $message"

/** The exception an attempt fails with when its worker reported a failure. */
final class ReportedFailure(val report: FailureReport) extends Exception(report.text)

object FailureReport:
  /** Backtrace lines kept, and the longest error class, message and backtrace line. */
  val maxBacktrace = 50
  val maxClass     = 200
  val maxMessage   = 4000
  val maxLine      = 500

  /** A report from the fields a worker sends, trimmed to the limits above. */
  def of(errorClass: Option[String], error: Option[String], backtrace: List[String],
      retry: Option[Boolean], service: Option[String]): FailureReport =
    FailureReport(
      errorClass.map(_.trim).filter(_.nonEmpty).getOrElse("RuntimeError").take(maxClass),
      error.map(_.trim).getOrElse("").take(maxMessage),
      backtrace.take(maxBacktrace).map(_.take(maxLine)),
      retry.getOrElse(true),
      service.map(_.trim).filter(_.nonEmpty).map(_.take(maxClass))
    )

  /** The one place a reported failure reaches the rest of the engine: called once for every
    * attempt that failed with a report, before the retry rules decide. It keeps the
    * backtrace on the job's timeline. Error groups and circuits keyed by `service` plug in
    * here. */
  def observe(job: Job, attempt: Int, report: FailureReport, recorder: Recorder): UIO[Unit] =
    val service = report.service.fold("")(s => s" (service $s)")
    val trace   =
      if report.backtrace.isEmpty then "" else report.backtrace.mkString("\n", "\n", "")
    ZIO.when(report.backtrace.nonEmpty || report.service.isDefined)(
      recorder.event(job.id, EventKind.Log,
        s"attempt $attempt reported ${report.errorClass}$service$trace")).unit
