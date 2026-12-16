// The server card on the Overview: what runs where, since when.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.SystemInfo

object ServerCard:
  def view(info: SystemInfo): HtmlElement =
    div(
      cls := "card panel",
      div(cls := "panel-head", h2("Server"), span(cls := "pill", info.mode), Quiet.toggle),
      dl(
        cls := "facts",
        fact("Uptime", s"${Format.span(info.now - info.startedAt)} (since ${Format.stamp(info.startedAt)})"),
        fact("Version", info.version),
        fact("Host", s"${info.host}, process ${info.pid}"),
        fact("Java", info.java),
        fact("System", s"${info.os}, ${Format.plural(info.cpus, "core")}"),
        fact("Data", s"${info.dataDir} (${Format.bytes(info.dataBytes)})"),
        fact("Machine", s"${Format.bytes(info.memoryTotal)} memory, ${Format.bytes(info.diskTotal)} disk"),
        fact("Readings", "every 5 s, the last 10 minutes are kept")
      )
    )

  private def fact(name: String, value: String): List[HtmlElement] =
    List(dt(name), dd(value))
