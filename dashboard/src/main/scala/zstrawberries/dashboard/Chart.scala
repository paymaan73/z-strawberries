// Small charts drawn as SVG: a line chart of readings over time (with its scale, its time
// span and a tooltip per reading), and a sparkline for a number tile.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.{svg as s, *}

object Chart:
  private val w = 300.0
  private val h = 72.0

  /** One series: its readings (oldest first), its CSS class and its name for the tooltip. */
  final case class Series(values: List[Double], css: String, name: String)

  /** A line chart from 0 to `max`. `times` are the readings' instants (epoch millis), `show`
    * writes a value as text. The first series also gets a filled area below it. */
  def lines(series: List[Series], max: Double, times: List[Long], show: Double => String,
      now: Long): HtmlElement =
    val top = if max <= 0 then 1.0 else max
    val count = series.headOption.fold(0)(_.values.size)
    val step = if count <= 1 then 0.0 else w / (count - 1)
    def y(v: Double): Double = h - 1 - (v / top).min(1.0).max(0.0) * (h - 2)
    def points(values: List[Double]): List[(Double, Double)] =
      values.zipWithIndex.map((v, i) => (i * step, y(v)))
    def path(ps: List[(Double, Double)]): String =
      ps.map((x, py) => f"$x%.1f,$py%.1f").mkString("M", " L", "")
    val first = series.headOption.map(_.values).getOrElse(Nil)
    val summary =
      if first.isEmpty then "No readings yet"
      else
        val name = series.head.name
        s"$name: now ${show(first.last)}, highest ${show(first.max)}, average ${show(first.sum / first.size)}"
    div(
      cls := "chart",
      div(
        cls := "chart-plot",
        // The scale: the top value at the top line, 0 at the bottom.
        span(cls := "chart-y top", show(top)),
        span(cls := "chart-y zero", "0"),
        s.svg(
          s.viewBox := s"0 0 $w $h",
          s.preserveAspectRatio := "none",
          s.role := "img",
          s.svgAttr("aria-label", com.raquo.laminar.codecs.StringAsIsCodec, None) := summary,
          // Grid: the top, the middle and the bottom line.
          List(1.0, h / 2, h - 1).map(gy =>
            s.line(s.cls := "grid", s.x1 := "0", s.x2 := w.toString, s.y1 := gy.toString, s.y2 := gy.toString)),
          Option.when(first.size > 1)(
            s.path(s.cls := "area", s.d := s"${path(points(first))} L$w,$h L0,$h Z")).toList,
          series.filter(_.values.size > 1).map(sr => s.path(s.cls := sr.css, s.d := path(points(sr.values)))),
          // One invisible column per reading: its tooltip says the time and the values.
          (0 until count).toList.map { i =>
            val at = times.lift(i).fold("")(t => Format.clock(t) + ": ")
            val values = series.flatMap(sr => sr.values.lift(i).map(v => s"${sr.name} ${show(v)}")).mkString(", ")
            s.rect(s.cls := "hit", s.x := ((i * step) - step / 2).max(0).toString, s.y := "0",
              s.width := step.max(1).toString, s.height := h.toString,
              s.titleTag(at + values))
          }
        ),
        Option.when(count < 2)(span(cls := "chart-empty", "Collecting readings..."))
      ),
      div(
        cls := "chart-x",
        span(times.headOption.fold("")(t => s"${Format.span(now - t)} ago")),
        span("now")
      )
    )

  /** A sparkline: the shape of a number over time, without a scale (the tile shows the number). */
  def spark(values: List[Double], label: String): HtmlElement =
    val sw = 120.0
    val sh = 28.0
    val lo = values.minOption.getOrElse(0.0)
    val hi = values.maxOption.getOrElse(0.0)
    val range = if hi - lo <= 0 then 1.0 else hi - lo
    val step = if values.size <= 1 then 0.0 else sw / (values.size - 1)
    val ps = values.zipWithIndex.map((v, i) =>
      (i * step, if hi == lo then sh / 2 else sh - 2 - (v - lo) / range * (sh - 4)))
    val d = ps.map((x, y) => f"$x%.1f,$y%.1f").mkString("M", " L", "")
    div(
      cls := "spark",
      title := label,
      if ps.size < 2 then emptyNode
      else
        s.svg(
          s.viewBox := s"0 0 $sw $sh",
          s.preserveAspectRatio := "none",
          s.svgAttr("aria-hidden", com.raquo.laminar.codecs.StringAsIsCodec, None) := "true",
          s.path(s.cls := "spark-area", s.d := s"$d L$sw,$sh L0,$sh Z"),
          s.path(s.cls := "spark-line", s.d := d),
          ps.lastOption.toList.map((x, y) =>
            s.circle(s.cls := "spark-dot", s.cx := x.toString, s.cy := y.toString, s.r := "2.5"))
        )
    )
