// A friendly empty state: an icon, what is (not) there, a hint and maybe a button.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*

object EmptyState:
  def apply(icon: String, title: String, hint: String, action: Option[HtmlElement]): HtmlElement =
    div(
      cls := "empty-state",
      span(cls := "empty-icon", Icons(icon)),
      strong(title),
      Option.when(hint.nonEmpty)(p(cls := "muted", hint)),
      action
    )
