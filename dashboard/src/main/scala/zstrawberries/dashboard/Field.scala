// Building blocks for forms: a labelled field, a text box, and a drop-down list.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*

object Field:
  /** A caption above an input, and a short hint below it. */
  def apply(caption: String, hint: String, input: HtmlElement): HtmlElement =
    label(cls := "field", span(cls := "field-caption", caption), input, small(hint))

  /** A caption over a group of inputs (a payload editor, the retry rules, the timing). */
  def group(caption: String, content: Modifier[HtmlElement]*): HtmlElement =
    fieldSet(cls := "field", legend(cls := "field-caption", caption), content)

  /** A one-line text box that keeps its text in `text`. */
  def textBox(text: Var[String], example: String): HtmlElement =
    input(
      typ := "text",
      placeholder := example,
      controlled(value <-- text, onInput.mapToValue --> text)
    )

  /** A search box: the text follows every key press. */
  def search(text: Var[String], example: String): HtmlElement =
    input(
      typ := "search",
      placeholder := example,
      controlled(value <-- text, onInput.mapToValue --> text)
    )

  /** A number box. */
  def number(text: Var[String], example: String): HtmlElement =
    input(typ := "number", minAttr := "1", placeholder := example,
      controlled(value <-- text, onInput.mapToValue --> text))

  /** A multi-line text box (for JSON). */
  def textBlock(text: Var[String], lines: Int): HtmlElement =
    textArea(rows := lines, controlled(value <-- text, onInput.mapToValue --> text))

  /** A drop-down list. The first entry, `empty`, stands for "" (nothing chosen). */
  def choice(chosen: Var[String], options: Signal[List[String]], empty: String): HtmlElement =
    select(
      onChange.mapToValue --> chosen,
      option(value := "", empty),
      // The chosen entry stays selected when the list is redrawn (it arrives later).
      children <-- options.map(_.map(name => option(value := name, name))),
      value <-- chosen.signal.combineWith(options).map(_._1)
    )
