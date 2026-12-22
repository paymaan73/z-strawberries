// Small line icons for the navigation and the page parts, drawn as inline SVG (24 x 24, one
// stroke in the text color), so the dashboard needs no icon font and works offline.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.{svg as s, *}

object Icons:
  private val hidden    = s.svgAttr("aria-hidden", com.raquo.laminar.codecs.StringAsIsCodec, None)
  private val focusable = s.svgAttr("focusable", com.raquo.laminar.codecs.StringAsIsCodec, None)

  // Each icon is a list of SVG path lines.
  private val paths: Map[String, List[String]] = Map(
    "overview"  -> List("M4 4h7v7H4z", "M13 4h7v4h-7z", "M13 10h7v10h-7z", "M4 13h7v7H4z"),
    "busy"      -> List("M3 12h4l3-8 4 16 3-8h4"),
    "jobs"      -> List("M9 6h11", "M9 12h11", "M9 18h11", "M4 6h1", "M4 12h1", "M4 18h1"),
    "scheduled" -> List("M12 21a9 9 0 1 0 0-18 9 9 0 0 0 0 18z", "M12 7v5l3 2"),
    "batches"   -> List("M12 3 3 8l9 5 9-5z", "M3 13l9 5 9-5", "M3 17.5l9 5 9-5"),
    "alerts"    -> List("M6 16V11a6 6 0 1 1 12 0v5l2 2H4z", "M10 21h4"),
    "circuits"  -> List("M13 2 4 14h7l-1 8 9-12h-7z"),
    "errors"    -> List("M8 8a4 4 0 0 1 8 0v1H8z", "M7 9h10v5a5 5 0 0 1-10 0z", "M12 12v7",
                        "M3 13h4", "M17 13h4", "M4 8l3 2", "M20 8l-3 2", "M4 19l3-2", "M20 19l-3-2"),
    "key"       -> List("M15 4a5 5 0 1 1-4.6 7L4 17.4V20h2.6v-2h2v-2h2l1.2-1.2A5 5 0 0 1 15 4z", "M16 8h.01"),
    "schemas"   -> List("M8 3H7a2 2 0 0 0-2 2v4a2 2 0 0 1-2 2 2 2 0 0 1 2 2v4a2 2 0 0 0 2 2h1",
                        "M16 3h1a2 2 0 0 1 2 2v4a2 2 0 0 0 2 2 2 2 0 0 0-2 2v4a2 2 0 0 1-2 2h-1"),
    "workers"   -> List("M8 8 4 12l4 4", "M16 8l4 4-4 4", "M14 5l-4 14"),
    "usage"     -> List("M4 20V10", "M10 20V4", "M16 20v-7", "M22 20H2"),
    "topics"    -> List("M5 12a7 7 0 0 1 14 0", "M8.5 12a3.5 3.5 0 0 1 7 0", "M12 12v9", "M2 12a10 10 0 0 1 20 0"),
    "console"   -> List("M4 5h16a1 1 0 0 1 1 1v12a1 1 0 0 1-1 1H4a1 1 0 0 1-1-1V6a1 1 0 0 1 1-1z", "M7 10l3 2-3 2", "M12 15h5"),
    "backup"    -> List("M4 7c0-1.7 3.6-3 8-3s8 1.3 8 3-3.6 3-8 3-8-1.3-8-3z", "M4 7v10c0 1.7 3.6 3 8 3s8-1.3 8-3V7",
                        "M4 12c0 1.7 3.6 3 8 3s8-1.3 8-3"),
    "cluster"   -> List("M4 4h16v6H4z", "M4 14h16v6H4z", "M8 7h.01", "M8 17h.01"),
    "projects"  -> List("M3 7a2 2 0 0 1 2-2h4l2 2h8a2 2 0 0 1 2 2v8a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2z"),
    "ask"       -> List("M21 12a8 8 0 0 1-11.6 7.1L4 20l1-4.6A8 8 0 1 1 21 12z", "M9 10h.01", "M12 10h.01", "M15 10h.01"),
    "admin"     -> List("M12 3l8 3v6c0 4.4-3.4 8.3-8 9-4.6-.7-8-4.6-8-9V6z", "M9.5 12l2 2 3.5-4"),
    "audit"     -> List("M14 3H6a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V9z", "M14 3v6h6", "M8 13h8", "M8 17h5"),
    "docs"      -> List("M4 19V5a2 2 0 0 1 2-2h13v16H6a2 2 0 0 0-2 2 2 2 0 0 0 2 2h13", "M8 7h7"),
    "plus"      -> List("M12 5v14", "M5 12h14"),
    "menu"      -> List("M4 6h16", "M4 12h16", "M4 18h16"),
    "close"     -> List("M6 6l12 12", "M18 6 6 18"),
    "collapse"  -> List("M4 4h16v16H4z", "M9 4v16", "M15 10l-2 2 2 2"),
    "expand"    -> List("M4 4h16v16H4z", "M9 4v16", "M13 10l2 2-2 2"),
    "external"  -> List("M14 4h6v6", "M20 4l-9 9", "M18 14v5a1 1 0 0 1-1 1H5a1 1 0 0 1-1-1V7a1 1 0 0 1 1-1h5"),
    "arrow"     -> List("M5 12h14", "M13 6l6 6-6 6"),
    "check"     -> List("M20 6 9 17l-5-5"),
    "check-circle" -> List("M12 21a9 9 0 1 0 0-18 9 9 0 0 0 0 18z", "M8 12l3 3 5-6"),
    "warning"   -> List("M12 3 2 20h20z", "M12 10v4", "M12 17h.01"),
    "error"     -> List("M12 21a9 9 0 1 0 0-18 9 9 0 0 0 0 18z", "M12 8v5", "M12 16h.01"),
    "info"      -> List("M12 21a9 9 0 1 0 0-18 9 9 0 0 0 0 18z", "M12 11v5", "M12 8h.01"),
    "disk"      -> List("M3 13h18v6H3z", "M5 13 7 5h10l2 8", "M7 16h.01", "M11 16h.01"),
    "pause"     -> List("M8 5v14", "M16 5v14"),
    "play"      -> List("M7 4l13 8-13 8z"),
    "moon"      -> List("M20 14.5A8 8 0 1 1 9.5 4a6.5 6.5 0 0 0 10.5 10.5z"),
    "server"    -> List("M4 4h16v7H4z", "M4 13h16v7H4z", "M8 7.5h.01", "M8 16.5h.01"),
    "chevron"   -> List("M9 6l6 6-6 6"),
    "inbox"     -> List("M3 13h5l2 3h4l2-3h5", "M5 5h14l2 8v6H3v-6z"),
    "signout"   -> List("M15 4h4v16h-4", "M10 8l-4 4 4 4", "M6 12h10")
  )

  /** The icon by name, decorative (hidden from screen readers: the text next to it says it). */
  def apply(name: String, extra: String = ""): SvgElement =
    s.svg(
      s.cls := s"icon $extra".trim,
      s.viewBox := "0 0 24 24",
      s.fill := "none",
      s.stroke := "currentColor",
      s.strokeWidth := "1.75",
      s.strokeLineCap := "round",
      s.strokeLineJoin := "round",
      hidden := "true",
      focusable := "false",
      paths.getOrElse(name, Nil).map(d => s.path(s.d := d))
    )
