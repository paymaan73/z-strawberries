// A small line chart (SVG) of readings over time, scaled from 0 to `max`.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.{svg as s, *}

object Chart:
  private val w = 300.0
  private val h = 64.0

  /** Each series with its CSS class; the first one also gets a filled area below it. */
  def lines(series: List[(List[Double], String)], max: Double, scale: String = ""): HtmlElement =
    val top = if max <= 0 then 1.0 else max
    def points(values: List[Double]): List[(Double, Double)] =
      val step = if values.size <= 1 then 0.0 else w / (values.size - 1)
      values.zipWithIndex.map((v, i) => (i * step, h - 2 - (v / top).min(1.0).max(0.0) * (h - 4)))
    def path(ps: List[(Double, Double)]): String =
      ps.map((x, y) => f"$x%.1f,$y%.1f").mkString("M", " L", "")
    div(
      cls := "chart",
      s.svg(
        s.viewBox := s"0 0 $w $h",
        s.preserveAspectRatio := "none",
        series.headOption.map(_._1).map(points).filter(_.size > 1).map { ps =>
          s.path(s.cls := "area", s.d := s"${path(ps)} L$w,$h L0,$h Z")
        }.toList,
        series.map((values, css) => points(values)).zip(series.map(_._2)).filter(_._1.size > 1).map {
          (ps, css) => s.path(s.cls := css, s.d := path(ps))
        }
      ),
      if series.headOption.forall(_._1.size < 2) then span(cls := "chart-empty", "collecting readings...")
      else span(cls := "chart-scale", scale)
    )
