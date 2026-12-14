// Shows data that comes from the server: "Loading...", the error, or the real view.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*

object Loaded:
  def view[A](data: Signal[Option[Reply[A]]])(render: A => HtmlElement): Signal[HtmlElement] =
    data.map {
      case None               => p(cls := "muted", "Loading...")
      case Some(Left(error))  => p(cls := "message error", error)
      case Some(Right(value)) => render(value)
    }
