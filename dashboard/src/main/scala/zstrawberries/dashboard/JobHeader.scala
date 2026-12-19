// The top of a job's page: what the job is (id, queue, handler, key, priority, unique key,
// limits, payload), how it is going (status, attempts, error) and, in one sentence, what
// that status means.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import org.scalajs.dom
import zstrawberries.model.*

object JobHeader:
  /** The title, the status in a sentence, and the error. */
  def heading(d: JobDetails): HtmlElement =
    val job = d.job
    div(
      cls := "job-header",
      h1(job.handler, " ", Badge.status(job.status)),
      p(cls := "lead", explain(d)),
      job.error.map(text => p(cls := "message error block", strong("Error: "), text))
    )

  /** What the job is, as a card of names and values. Built once and updated in place, so a
    * focused link (the queue, the batch) keeps its focus while a running job reloads. */
  def facts(d: Signal[JobDetails]): HtmlElement =
    val job = d.map(_.job)
    dl(
      cls := "card job-facts",
      fact("id", child <-- job.map(_.id).distinct.map(id => span(code(id), " ", copyButton(id)))),
      fact("queue", child <-- job.map(_.queue).distinct.map(q => Router.link(Page.Jobs(queue = q), q))),
      fact("handler", text <-- job.map(_.handler)),
      fact("partition key", child <-- job.map(_.key).distinct.map(_.fold[Node](span(cls := "muted", "-"))(code(_)))),
      fact("priority", child <-- job.map(_.priority).distinct.map(p =>
        span(JobsTable.priority(p), " ",
          span(cls := "muted small", Priority.describe(p).dropWhile(_ != '('))))),
      optional("unique key", job.map(_.unique).distinct)(u =>
        span(code(u.key), span(cls := "muted small", s" held ${u.describe}"))),
      fact("attempts", text <-- job.map(_.attempts.toString)),
      optional("runtime limit", job.map(_.maxRuntimeSeconds).distinct)(s =>
        s"${Format.span(s * 1000)} over all attempts"),
      optional("stuck after", job.map(_.stuckAfterSeconds).distinct)(s =>
        s"${Format.span(s * 1000)} without activity"),
      optional("error code", job.map(_.errorCode).distinct)(c => code(c)),
      optional("idempotency key", job.map(_.idempotencyKey).distinct)(k => code(k)),
      optional("batch", job.map(_.batch).distinct)(b =>
        Router.link(Page.Batch(b.id), if b.name.isEmpty then b.id else b.name)),
      fact("created", text <-- job.map(j => Format.stamp(j.createdAt))),
      fact("updated", text <-- job.map(j => Format.stamp(j.updatedAt))),
      fact("repeats", text <-- job.map(Format.repeats)),
      optional("used", job.map(_.usage.filter(_.nonEmpty)).distinct)(u => usage(u)),
      fact("payload", child <-- job.map(_.payload).distinct.map(payload))
    )

  // A name and value that only some jobs have: both are left out when there is no value.
  private def optional[A](name: String, value: Signal[Option[A]])(draw: A => Modifier[HtmlElement]): Modifier[HtmlElement] =
    children <-- value.map(_.toList.flatMap(a => List(dt(name), dd(draw(a)))))

  /** The status in a sentence, so nobody has to know what "Interrupted" implies. */
  def explain(d: JobDetails): String =
    val job     = d.job
    val effects = Format.plural(d.sideEffects.size, "side effect")
    val undone  = d.sideEffects.count(_.undo == UndoStatus.Undone)
    job.status match
      case JobStatus.Scheduled   => job.runAt.fold("Waits for its time.")(_ => s"Will run at ${Format.nextRun(job)}.")
      case JobStatus.Waiting     => "Waits for its child jobs to finish."
      case JobStatus.Enqueued    => "Waits in its queue for a free worker."
      case JobStatus.Running     => s"A worker runs it right now ($effects so far)."
      case JobStatus.Succeeded   => s"Finished successfully with $effects."
      case JobStatus.Failed if job.error.exists(_.startsWith("force killed")) =>
        "Force killed: it was closed without waiting for it and will not run again by itself. " +
          "A side effect it had started may still have finished; check before running it again."
      case JobStatus.Failed      =>
        val tries = if job.attempts > 0 then s" after ${Format.plural(job.attempts, "attempt")}" else ""
        s"Failed$tries and will not run again by itself."
      case JobStatus.Stopped     => s"Stopped by a person; $undone of $effects undone, newest first."
      case JobStatus.Interrupted => s"Interrupted by a person; its $effects were kept."
      case JobStatus.Cancelled   => "Cancelled before it finished."
      case JobStatus.Dropped     => "Dropped because its queue was full."

  /** "CPU 1.2 s, memory 140 MB (allocated)": what the job used while it ran. */
  def usage(u: JobUsage): String =
    val kind = if u.peakRssBytes > 0 then "peak" else "allocated"
    s"CPU ${Format.cpu(u.cpuMillis)}, memory ${Format.memory(u.memoryBytes)} ($kind)"

  private def copyButton(text: String): HtmlElement =
    button(
      cls := "button tiny", typ := "button", "Copy",
      title := "Copy the job id",
      onClick --> { _ =>
        dom.window.navigator.clipboard.writeText(text)
        Toast.ok("Job id copied")
      }
    )

  private def fact(name: String, value: Modifier[HtmlElement]): Modifier[HtmlElement] =
    Seq(dt(name), dd(value))

  private def payload(values: Map[String, String]): HtmlElement =
    if values.isEmpty then span(cls := "muted", "empty")
    else
      span(cls := "payload", values.toList.sortBy(_._1).map((k, v) => span(cls := "kv", code(k), " ", v)))
