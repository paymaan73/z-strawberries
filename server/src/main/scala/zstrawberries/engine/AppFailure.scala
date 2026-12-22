// What an application says about a failed attempt it ran: a webhook receiver in its failure
// answer, an external worker in its fail call. One shape and one path for both:
//
//   {"error_class":"RuntimeError","error":"message","backtrace":["app/jobs/x.rb:12", ...],
//    "service":"urmcore","retry":true}
//
// The attempt fails with an AppError; the runner then
//   - makes "RuntimeError: message" the job's error and RuntimeError its error code (retry
//     rules match it), and groups the failure by class and message (docs/errors.md);
//   - keeps the backtrace (at most 50 lines) with the attempt;
//   - with retry: false gives up at once, without further attempts;
//   - counts the failure for the circuit of the service, when one is named
//     (docs/circuit-breaker.md, "Circuits by service").
package zstrawberries.engine

import zio.json.*
import zio.json.ast.Json

final case class AppFailure(
    errorClass: Option[String] = None,
    error: Option[String] = None,
    backtrace: List[String] = Nil,
    service: Option[String] = None,
    retry: Boolean = true
):
  /** "RuntimeError: message", "RuntimeError", "message", or `fallback` without either. */
  def text(fallback: String): String =
    (errorClass, error) match
      case (Some(c), Some(e)) => s"$c: $e"
      case (Some(c), None)    => c
      case (None, Some(e))    => e
      case (None, None)       => fallback

  /** True when it says more than "the call failed". */
  def nonEmpty: Boolean =
    errorClass.isDefined || error.isDefined || backtrace.nonEmpty || service.isDefined || !retry

object AppFailure:
  /** Backtrace lines kept per attempt, and characters per line. */
  val maxBacktrace = 50
  val maxLine      = 500
  val maxClass     = 200
  val maxError     = 4000

  /** The header that names the service, equivalent to the body's `service`. */
  val serviceHeader = "X-ZS-Service"

  /** A failure from its fields, cleaned: blank values dropped, texts cut to their limits,
    * the backtrace cut to 50 lines (a single text is split at its line breaks). */
  def of(errorClass: Option[String], error: Option[String], backtrace: List[String],
      service: Option[String], retry: Boolean): AppFailure =
    def clean(v: Option[String], max: Int) = v.map(_.trim).filter(_.nonEmpty).map(_.take(max))
    val lines = backtrace.flatMap(_.split("\r?\n").toList).map(_.stripTrailing)
      .filter(_.trim.nonEmpty).take(maxBacktrace).map(l => Redact.text(l.take(maxLine)))
    AppFailure(clean(errorClass, maxClass), clean(error, maxError).map(Redact.text), lines,
      clean(service, 100), retry)

  /** The failure in a JSON object (a webhook's failure answer, an external worker's fail
    * call). None when the text is not a JSON object or names none of the fields. */
  def fromJson(text: String): Option[AppFailure] =
    text.trim match
      case t if t.startsWith("{") =>
        t.fromJson[Json].toOption.collect { case o: Json.Obj => o }.flatMap(fromObject)
      case _ => None

  def fromObject(o: Json.Obj): Option[AppFailure] =
    val fields = o.fields.toMap
    def str(name: String): Option[String] = fields.get(name).flatMap {
      case Json.Str(v)  => Some(v)
      case Json.Num(v)  => Some(v.toString)
      case Json.Bool(v) => Some(v.toString)
      case _            => None
    }
    val trace = fields.get("backtrace").toList.flatMap {
      case Json.Arr(items) => items.toList.collect { case Json.Str(l) => l }
      case Json.Str(text)  => List(text)
      case _               => Nil
    }
    val retry = fields.get("retry") match
      case Some(Json.Bool(false)) => false
      case Some(Json.Str(v))      => !v.trim.equalsIgnoreCase("false")
      case _                      => true
    val known = List("error_class", "error", "backtrace", "service", "retry").exists(fields.contains)
    Option.when(known)(of(str("error_class"), str("error"), trace, str("service"), retry))

  /** What a failed webhook call's answer says: its JSON body and its X-ZS-Service header
    * (the body's `service` wins). None when it says nothing. */
  def fromResponse(e: HttpStatusError): Option[AppFailure] =
    val header = e.headers.get(serviceHeader.toLowerCase).map(_.trim).filter(_.nonEmpty)
    val body   = fromJson(e.body)
    val merged = body match
      case Some(f) => f.copy(service = f.service.orElse(header.map(_.take(100))))
      case None    => AppFailure(service = header.map(_.take(100)))
    Option.when(merged.nonEmpty)(merged)

/** A failed attempt with what the app said about it. Its code is the app's error class
  * (retry rules match it), else the code of the error it wraps (HttpStatusError for a
  * webhook). The wrapped error stays its cause, so the circuit breakers still see the HTTP
  * status (HostNames.classify). */
final class AppError(val failure: AppFailure, wrapped: Option[Throwable] = None)
    extends JobError(
      failure.errorClass.getOrElse(wrapped.fold("AppError")(RetryPolicy.codeOf)),
      failure.text(wrapped.flatMap(w => Option(w.getMessage)).getOrElse("the app reported a failure"))):
  wrapped.foreach(initCause)

  /** The class the error groups use (docs/errors.md). */
  def errorClass: String = code

  /** The message without the class, for grouping. */
  def bareMessage: String =
    failure.error.getOrElse(wrapped.flatMap(w => Option(w.getMessage)).getOrElse(getMessage))

object AppError:
  /** A failed call's error, with what its answer says when it says anything. */
  def fromCall(error: Throwable): Throwable =
    error match
      case h: HttpStatusError => AppFailure.fromResponse(h).fold(error)(f => AppError(f, Some(h)))
      case other              => other
