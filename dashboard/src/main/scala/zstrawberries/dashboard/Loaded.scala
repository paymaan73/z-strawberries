// Shows data that comes from the server: a grey placeholder while it loads, the error with
// a way forward, or the real view.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import org.scalajs.dom

object Loaded:
  def view[A](data: Signal[Option[Reply[A]]], height: Int = 120)(render: A => HtmlElement): Signal[HtmlElement] =
    data.map {
      case None               => placeholder(height)
      case Some(Left(error))  => problem(error)
      case Some(Right(value)) => render(value)
    }

  /** Like `view`, but the view is built once and then follows the data: a reload changes
    * the numbers and rows in place, so the keyboard focus, the scroll position and anything
    * opened stay. A new view is built only when the state changes (loading, an error, data). */
  def live[A](data: Signal[Option[Reply[A]]], height: Int = 120)(render: Signal[A] => HtmlElement)
      : Signal[HtmlElement] =
    data.distinctBy {
      case None               => "loading"
      case Some(Left(error))  => s"error: $error"
      case Some(Right(_))     => "data"
    }.map {
      case None               => placeholder(height)
      case Some(Left(error))  => problem(error)
      case Some(Right(first)) =>
        val latest = Var(first)
        render(latest.signal).amend(data --> {
          case Some(Right(value)) => latest.set(value)
          case _                  => ()
        })
    }

  /** A grey block in the size of what is coming, so the page does not jump when it arrives. */
  def placeholder(height: Int): HtmlElement =
    div(cls := "skeleton", aria.busy := true, minHeight := s"${height}px", span(cls := "skeleton-text", "Loading..."))

  /** An error: what went wrong, in words, and buttons to go on. */
  def problem(error: String, title: String = "", note: String = "", back: Option[(Page, String)] = None,
      retry: () => Unit = () => dom.window.location.reload()): HtmlElement =
    val heading =
      if error == Http.offline then "Can not reach the server"
      else if title.nonEmpty then title
      else "Something went wrong"
    div(
      cls := "error-state",
      role := "alert",
      strong(cls := "error-title", heading),
      p(error),
      Option.when(note.nonEmpty && error != Http.offline)(p(cls := "muted", note)),
      div(
        cls := "actions",
        button(typ := "button", cls := "button", "Try again", onClick --> (_ => retry())),
        back.map((page, text) => Router.link(page, cls := "button", text))
      )
    )
