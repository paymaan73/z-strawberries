// A small table editor for a payload: one row per name and value, so nobody has to type
// JSON. Jobs and events carry a Map[String, String].
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*

object KeyValues:
  final case class Row(id: Int, name: String, value: String)

  final class Editor(start: List[(String, String)]):
    private var lastId = 0
    private def next(name: String, value: String): Row =
      lastId += 1
      Row(lastId, name, value)

    val rows: Var[List[Row]] = Var(start.map(next) :+ next("", ""))

    /** The rows with a name. */
    def values: Map[String, String] =
      rows.now().filter(_.name.trim.nonEmpty).map(r => r.name.trim -> r.value).toMap

    def reset(to: List[(String, String)]): Unit = rows.set(to.map(next) :+ next("", ""))

    private def change(id: Int)(f: Row => Row): Unit = rows.update(_.map(r => if r.id == id then f(r) else r))

    def view: HtmlElement =
      div(
        cls := "kv-editor",
        children <-- rows.signal.split(_.id) { (id, start, _) =>
          div(
            cls := "kv-row",
            input(typ := "text", placeholder := "name", value := start.name,
              onInput.mapToValue --> (v => change(id)(_.copy(name = v)))),
            input(typ := "text", placeholder := "value", value := start.value,
              onInput.mapToValue --> (v => change(id)(_.copy(value = v)))),
            button(cls := "button tiny", typ := "button", title := "Remove this field", "Remove",
              onClick --> (_ => rows.update(_.filterNot(_.id == id))))
          )
        },
        button(cls := "button tiny", typ := "button", "Add field",
          onClick --> (_ => rows.update(_ :+ next("", ""))))
      )
