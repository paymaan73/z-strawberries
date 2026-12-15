// The top of a job's page: what the job is (id, queue, handler, key, payload), how it is
// going (status, attempts, error) and, in one sentence, what that status means.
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

  /** What the job is, as a card of names and values. */
  def facts(d: JobDetails): HtmlElement =
    val job = d.job
    dl(
      cls := "card job-facts",
      fact("id", span(code(job.id), " ", copyButton(job.id))),
      fact("queue", Router.link(Page.Jobs(queue = job.queue), job.queue)),
      fact("handler", job.handler),
      fact("partition key", job.key.fold[Node](span(cls := "muted", "-"))(code(_))),
      fact("attempts", job.attempts.toString),
      job.errorCode.map(c => fact("error code", code(c))),
      job.idempotencyKey.map(k => fact("idempotency key", code(k))),
      job.batch.map(b => fact("batch", Router.link(Page.Batch(b.id), if b.name.isEmpty then b.id else b.name))),
      fact("created", Format.stamp(job.createdAt)),
      fact("updated", Format.stamp(job.updatedAt)),
      fact("repeats", Format.repeats(job)),
      job.usage.filter(_.nonEmpty).map(u => fact("used", usage(u))),
      fact("payload", payload(job.payload))
    )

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
