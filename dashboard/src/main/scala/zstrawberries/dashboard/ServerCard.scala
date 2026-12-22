// The server card on the Overview: what runs where and since when, in short; the rest
// (Java, system, data directory, machine, readings) one click away.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.SystemInfo

object ServerCard:
  def view(info: Signal[SystemInfo]): HtmlElement =
    div(
      cls := "card server-card",
      div(cls := "card-title-row",
        h2(cls := "card-title", "Server"),
        span(cls := "pill", text <-- info.map(_.mode))),
      dl(
        cls := "facts",
        fact("Version", info.map(_.version)),
        fact("Uptime", info.map(i => Format.span(i.now - i.startedAt))),
        fact("Started", info.map(i => Format.stamp(i.startedAt))),
        fact("Host", info.map(i => s"${i.host}, process ${i.pid}"))
      ),
      htmlTag("details")(
        cls := "more",
        htmlTag("summary")("System details"),
        dl(
          cls := "facts",
          fact("Java", info.map(_.java)),
          fact("System", info.map(i => s"${i.os}, ${Format.plural(i.cpus, "core")}")),
          fact("Data", info.map(i => s"${i.dataDir} (${Format.bytes(i.dataBytes)})")),
          fact("Machine", info.map(i => s"${Format.bytes(i.memoryTotal)} memory, ${Format.bytes(i.diskTotal)} disk")),
          fact("Readings", Val("every 5 s, the last 10 minutes are kept"))
        )
      )
    )

  private def fact(name: String, value: Signal[String]): List[HtmlElement] =
    List(dt(name), dd(text <-- value))
