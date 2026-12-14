// Resource usage on the Overview: CPU, memory, threads and storage, each with its current
// value and a chart of the last 10 minutes (one reading every 5 s).
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.SystemInfo

object ResourceCards:
  def view(info: SystemInfo): HtmlElement =
    val h = info.history
    // Charts are scaled to what was used, with some room above, so changes are visible.
    def roomy(values: List[Double], least: Double) = (values.maxOption.getOrElse(0.0) * 1.25).max(least)
    val cpuTop  = roomy(h.flatMap(s => List(s.cpu, s.systemCpu)), 0.05).min(1.0)
    val heapTop = roomy(h.map(_.heapUsed.toDouble), 1.0).max(info.heapCommitted.toDouble)
    div(
      cls := "resources",
      card(
        "CPU", Format.percent(info.current.cpu), "of all cores, this server",
        WorkersCard.meter((info.current.cpu * 1000).toLong, 1000),
        Chart.lines(List(h.map(_.cpu) -> "line", h.map(_.systemCpu) -> "line faint"), cpuTop,
          s"top ${Format.percent(cpuTop)}; dashed: the whole machine"),
        s"Machine ${Format.percent(info.current.systemCpu)}, ${Format.plural(info.cpus, "core")}" +
          (if info.loadAverage >= 0 then f", load ${info.loadAverage}%.2f" else "")
      ),
      card(
        "Memory", Format.bytes(info.heapUsed), s"heap used of ${Format.bytes(info.heapMax)}",
        WorkersCard.meter(info.heapUsed, info.heapMax),
        Chart.lines(List(h.map(_.heapUsed.toDouble) -> "line"), heapTop, s"top ${Format.bytes(heapTop.toLong)}"),
        s"Committed ${Format.bytes(info.heapCommitted)}, other ${Format.bytes(info.nonHeapUsed)}, " +
          s"machine ${Format.bytes(info.memoryFree)} free of ${Format.bytes(info.memoryTotal)}"
      ),
      card(
        "Threads", info.threads.toString, s"live, peak ${info.peakThreads}",
        div(cls := "meter-gap"),
        Chart.lines(List(h.map(_.threads.toDouble) -> "line"), roomy(h.map(_.threads.toDouble), 1.0),
          s"top ${roomy(h.map(_.threads.toDouble), 1.0).toInt}"),
        s"Garbage collection: ${info.gcCount} runs, ${Format.duration(info.gcMillis)} in total"
      ),
      card(
        "Storage", Format.bytes(info.dataBytes), "job log on disk",
        // The bar is the machine's disk, not the job log: its caption says so.
        div(
          cls := "meter-labelled",
          span(cls := "small muted",
            s"Machine disk: ${Format.percent(1 - info.diskFree.toDouble / info.diskTotal.max(1))} used"),
          WorkersCard.meter(info.diskTotal - info.diskFree, info.diskTotal)
        ),
        div(cls := "disk", s"${Format.bytes(info.diskFree)} free of ${Format.bytes(info.diskTotal)} on this machine"),
        "The job log is this server's data; the disk is shared with everything else on the machine."
      )
    )

  private def card(title: String, value: String, caption: String, bar: HtmlElement,
      chart: HtmlElement, foot: String): HtmlElement =
    div(
      cls := "card resource",
      span(cls := "resource-title", title),
      div(cls := "resource-value", strong(value), span(caption)),
      bar,
      chart,
      p(cls := "muted small", foot)
    )
