// The assistant's answers as simple Markdown: headings, paragraphs, bullet and numbered
// lists, fenced code, `code`, **bold**, and job ids as links to their page. Only these; any
// HTML in the text is shown as text, never run.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import com.raquo.laminar.nodes.TextNode

object Markdown:
  private val jobId = "[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}".r
  private val inline =
    "(`[^`]+`|\\*\\*[^*]+\\*\\*|[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})".r
  private val bullet = "^\\s*[-*] (.*)$".r
  private val number = "^\\s*\\d+[.)] (.*)$".r
  private val head = "^(#{1,4}) (.*)$".r

  def render(text: String): List[HtmlElement] =
    blocks(text.linesIterator.toList, Nil).reverse

  // Lines become blocks: a fence until its end, a list while its items go on, a paragraph
  // until an empty line.
  private def blocks(lines: List[String], out: List[HtmlElement]): List[HtmlElement] =
    lines match
      case Nil                         => out
      case l :: rest if l.trim.isEmpty => blocks(rest, out)
      case l :: rest if l.trim.startsWith("```") =>
        val (code, after) = rest.span(!_.trim.startsWith("```"))
        blocks(after.drop(1), pre(cls := "md-code", code.mkString("\n")) :: out)
      case head(level, title) :: rest =>
        blocks(rest, (if level.length <= 2 then h3(spans(title)) else h4(spans(title))) :: out)
      case (l @ bullet(_)) :: _ =>
        val (items, after) = lines.span(x => bullet.matches(x))
        blocks(after, ul(items.collect { case bullet(t) => li(spans(t)) }) :: out)
      case (l @ number(_)) :: _ =>
        val (items, after) = lines.span(x => number.matches(x))
        blocks(after, ol(items.collect { case number(t) => li(spans(t)) }) :: out)
      case _ =>
        val (para, after) = lines.span(x =>
          x.trim.nonEmpty && !x.trim.startsWith("```") &&
            !bullet.matches(x) && !number.matches(x) && !head.matches(x))
        blocks(
          after,
          p(
            para.zipWithIndex.flatMap((t, i) =>
              (if i > 0 then List(br()) else Nil) ++ spans(t))) :: out)

  /** One line with its inline marks. */
  def spans(text: String): List[Modifier[HtmlElement]] =
    var at = 0
    val parts = List.newBuilder[Modifier[HtmlElement]]
    inline.findAllMatchIn(text).foreach { m =>
      if m.start > at then parts += TextNode(text.substring(at, m.start))
      val s = m.matched
      parts += (
        if s.startsWith("`") then
          val inner = s.drop(1).dropRight(1)
          if jobId.matches(inner) then link(inner) else code(inner)
        else if s.startsWith("**") then strong(s.drop(2).dropRight(2))
        else link(s))
      at = m.end
    }
    if at < text.length then parts += TextNode(text.substring(at))
    parts.result()

  private def link(id: String): HtmlElement =
    Router.link(Page.JobDetail(id), cls := "md-job", title := s"Open job $id", code(id))
