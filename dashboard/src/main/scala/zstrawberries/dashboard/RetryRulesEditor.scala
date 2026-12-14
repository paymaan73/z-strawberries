// Retry rules for one job, row by row: an error code, what to do, how many attempts, and a
// job to run (a fix before the next attempt, or a follow-up when the job gives up).
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.*

final class RetryRulesEditor(queues: Signal[List[String]], handlers: Signal[List[String]]):
  private final case class Row(error: Var[String], action: Var[String], attempts: Var[String],
      queue: Var[String], handler: Var[String])

  private val rows = Var(List.empty[Row])

  private def newRow = Row(Var(""), Var("Retry"), Var(""), Var(""), Var(""))

  /** The rules typed so far (rows without an error code are left out), or what is wrong. */
  def rules: Either[String, List[RetryRule]] =
    rows.now().filter(_.error.now().trim.nonEmpty).foldLeft[Either[String, List[RetryRule]]](Right(Nil)) { (acc, row) =>
      acc.flatMap { done =>
        val code     = row.error.now().trim
        val action   = OnError.valueOf(row.action.now())
        val attempts = row.attempts.now().trim
        val followUp = Option.when(row.queue.now().nonEmpty && row.handler.now().nonEmpty)(
                         FollowUp(row.queue.now(), row.handler.now()))
        for
          n <- if attempts.isEmpty then Right(None)
               else attempts.toIntOption.filter(_ >= 1).map(Some(_)).toRight(s"$code: attempts must be a number from 1")
          _ <- Either.cond(action != OnError.FixThenRetry || followUp.isDefined, (),
                 s"$code: choose the queue and handler of the job that fixes it")
        yield done :+ RetryRule(code, action, n, followUp = followUp)
      }
    }

  def view: HtmlElement =
    div(
      cls := "rules-editor",
      children <-- rows.signal.map(_.map(row)),
      button(typ := "button", cls := "button tiny", "Add rule", onClick --> (_ => rows.update(_ :+ newRow)))
    )

  private def row(r: Row): HtmlElement =
    div(
      cls := "rule-row",
      input(placeholder := "error code, or *", controlled(value <-- r.error.signal, onInput.mapToValue --> r.error)),
      select(
        controlled(value <-- r.action.signal, onChange.mapToValue --> r.action),
        option(value := "Retry", "Retry"),
        option(value := "Fail", "Fail at once"),
        option(value := "FixThenRetry", "Run a job, then retry")
      ),
      input(placeholder := "attempts", typ := "number", minAttr := "1",
        controlled(value <-- r.attempts.signal, onInput.mapToValue --> r.attempts)),
      Field.choice(r.queue, queues, "job queue (optional)"),
      Field.choice(r.handler, handlers, "job handler"),
      button(typ := "button", cls := "button tiny", "Remove", onClick --> (_ => rows.update(_.filterNot(_ eq r))))
    )
