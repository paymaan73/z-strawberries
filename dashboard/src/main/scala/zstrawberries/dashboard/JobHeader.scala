// The top of a job's page: what the job is (id, queue, handler, key, payload) and how
// it is going (status, attempts, error).
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.Job

object JobHeader:
  def view(job: Job): HtmlElement =
    div(
      cls := "job-header",
      h1("Job ", code(Format.shortId(job.id)), " ", Badge.status(job.status)),
      dl(
        cls := "facts",
        fact("id", code(job.id)),
        fact("queue", job.queue),
        fact("handler", job.handler),
        fact("partition key", job.key.getOrElse("none")),
        fact("attempts", job.attempts.toString),
        fact("created", Format.dateTime(job.createdAt)),
        fact("updated", Format.dateTime(job.updatedAt)),
        fact("repeats", Format.repeats(job)),
        fact("payload", payload(job.payload))
      ),
      job.error.map(text => p(cls := "message error", text))
    )

  private def fact(name: String, value: Modifier[HtmlElement]): Modifier[HtmlElement] =
    Seq(dt(name), dd(value))
  private def payload(values: Map[String, String]): HtmlElement =
    if values.isEmpty then span(cls := "muted", "empty")
    else code(values.map((name, value) => s"$name=$value").mkString(", "))
