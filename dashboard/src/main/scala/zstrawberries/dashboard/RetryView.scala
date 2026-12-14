// What happens when this job fails, and what it has already done: the retry rules that
// apply (the job's own, then its queue's, then the queue's plain retries), the one that
// matched the last error, and the steps saved so far (a retry starts after them).
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.*

object RetryView:
  def view(job: Job, queue: Option[QueueConfig]): HtmlElement =
    val rules   = job.retry.map("this job" -> _) ++ queue.toList.flatMap(_.retry.map("queue" -> _))
    val matched = job.errorCode.flatMap(c => rules.map(_._2).find(r => r.error == c || r.error == "*"))
    val steps   = job.checkpoints.toList.sortBy(_._1)
    sectionTag(
      h2("Retries and saved progress"),
      p(cls := "muted small",
        "When an attempt fails, the first rule for its error code decides what happens. ",
        "Finished steps are saved: a retry, or a run after a restart, starts after them."),
      div(
        cls := "retry-grid",
        div(
          cls := "card panel",
          h3("Retry rules"),
          table(
            cls := "compact",
            thead(tr(th("From"), th("Error"), th("What happens"))),
            tbody(
              rules.map { (from, r) =>
                tr(
                  cls("matched") := matched.contains(r),
                  td(from), td(code(r.error)), td(RetryRule.describe(r).dropWhile(_ != ':').drop(2))
                )
              } ++ queue.toList.map(q =>
                tr(td("queue"), td(code("other errors")),
                  td(if q.maxAttempts <= 1 then "fail, no retries"
                     else s"retry, ${q.maxAttempts} attempts, ${q.backoffMillis} ms doubled each time")))
            )
          ),
          job.errorCode.map(c => p(cls := "small", "Last error: ", code(c),
            matched.fold(" (no rule: the queue's plain retries)")(r => s" (rule: ${RetryRule.describe(r)})")))
        ),
        div(
          cls := "card panel",
          h3(s"Saved progress (${steps.size})"),
          if steps.isEmpty then p(cls := "muted small", "Nothing saved yet. Handlers save steps with ctx.step.")
          else
            table(
              cls := "compact",
              thead(tr(th("Step or key"), th("Saved value"))),
              tbody(steps.map((k, v) => tr(td(k.stripPrefix("step:")), td(code(v.take(80))))))
            ),
          job.idempotencyKey.map(k => p(cls := "small", "Enqueued once with idempotency key ", code(k), "."))
        )
      )
    )
