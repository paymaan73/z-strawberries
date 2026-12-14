// What happens when this job fails, and what it has already done: the retry rules that
// apply (the job's own, then its queue's, then the queue's plain retries), the one that
// matched the last error, and the steps saved so far (a retry starts after them).
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zio.json.*
import zstrawberries.model.*

object RetryView:
  def view(job: Job, queue: Option[QueueConfig]): HtmlElement =
    val rules   = job.retry.map("this job" -> _) ++ queue.toList.flatMap(_.retry.map("queue" -> _))
    val matched = job.errorCode.flatMap(c => rules.map(_._2).find(r => r.error == c || r.error == "*"))
    val steps   = job.checkpoints.toList.sortWith((a, b) => before(a._1, b._1))
    val showAll = Var(false)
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
                     else s"retry, ${q.maxAttempts} attempts, waiting ${Format.duration(q.backoffMillis)} doubled each time")))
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
            div(
              child <-- showAll.signal.map { all =>
                val shown = if all then steps else steps.takeRight(shortList)
                table(
                  cls := "compact",
                  thead(tr(th("Step or key"), th("Saved value"))),
                  tbody(shown.map((k, v) => tr(td(k.stripPrefix("step:")), td(savedValue(v)))))
                )
              },
              Option.when(steps.size > shortList)(
                button(typ := "button", cls := "button link small",
                  child.text <-- showAll.signal.map(all =>
                    if all then s"Show the last $shortList only" else s"Show all ${steps.size}"),
                  onClick --> (_ => showAll.update(!_))))
            ),
          job.idempotencyKey.map(k => p(cls := "small", "Enqueued once with idempotency key ", code(k), "."))
        )
      )
    )

  private val shortList = 10

  // "row 2" comes before "row 10": runs of digits are compared as numbers.
  private def before(a: String, b: String): Boolean =
    val parts = "\\d+|\\D+".r
    val as = parts.findAllIn(a).toList
    val bs = parts.findAllIn(b).toList
    as.zip(bs).collectFirst {
      case (x, y) if x != y =>
        if x.head.isDigit && y.head.isDigit && x.length <= 18 && y.length <= 18 then
          if x.toLong != y.toLong then x.toLong < y.toLong else x < y
        else x < y
    }.getOrElse(as.size < bs.size)

  // A value saved as a JSON string is shown without its quotes and backslashes.
  private def savedValue(v: String): HtmlElement =
    val plain = v.fromJson[String].getOrElse(v)
    code(title := plain, if plain.length > 80 then plain.take(80) + "..." else plain)
