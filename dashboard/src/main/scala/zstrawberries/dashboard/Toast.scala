// Short notices in the corner ("Job 1cf0d6ef stopped, 14 side effects undone"). They go
// away by themselves after a few seconds, or when clicked.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import scala.scalajs.js.timers.setTimeout

object Toast:
  private final case class Notice(id: Int, text: String, ok: Boolean)

  private val notices = Var(List.empty[Notice])
  private var lastId  = 0

  def ok(text: String): Unit    = show(text, ok = true)
  def error(text: String): Unit = show(text, ok = false)

  private def show(text: String, ok: Boolean): Unit =
    lastId += 1
    val id = lastId
    notices.update(_ :+ Notice(id, text, ok))
    setTimeout(if ok then 4000 else 8000)(dismiss(id))

  private def dismiss(id: Int): Unit = notices.update(_.filterNot(_.id == id))

  def view: HtmlElement =
    div(
      cls := "toasts",
      children <-- notices.signal.split(_.id) { (id, notice, _) =>
        div(
          cls := (if notice.ok then "toast ok" else "toast error"),
          role := "status",
          onClick --> (_ => dismiss(id)),
          notice.text
        )
      }
    )
