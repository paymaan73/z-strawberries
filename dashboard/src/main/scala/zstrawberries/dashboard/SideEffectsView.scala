// The side effects a job did (HTTP calls and SQL queries) and whether each was undone.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.SideEffect

object SideEffectsView:
  def view(effects: List[SideEffect], running: Boolean): HtmlElement =
    if effects.isEmpty then p(cls := "muted", "No side effects recorded.")
    else
      table(
        thead(
          tr(th(cls := "opt", "#"), th("Kind"), th("Name"), th(cls := "opt", "Started"), th("Took"), th("Result"), th("Undo"))
        ),
        tbody(effects.map(row(_, running)))
      )

  private def row(effect: SideEffect, running: Boolean): HtmlElement =
    tr(
      td(cls := "opt", effect.seq.toString),
      td(span(cls := s"kind-tag kind-${effect.kind}", effect.kind)),
      td(cls := "wrap", effect.name, effect.error.map(text => div(cls := "error-text", text))),
      td(cls := "muted opt", Format.clockMillis(effect.startedAt)),
      td(cls := "nowrap", Format.duration(effect.durationMs)),
      td(Badge.result(effect.ok)),
      td(Badge.undo(effect.undo, running))
    )
