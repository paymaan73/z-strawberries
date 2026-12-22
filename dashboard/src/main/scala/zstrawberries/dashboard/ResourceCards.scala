// Resource usage on the Overview: CPU, memory, threads and storage, each with its current
// value, a chart of the last 10 minutes (one reading every 5 s; hover a reading for its
// values) and what it means. Storage shows the machine's disk, which the job log needs.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.SystemInfo

object ResourceCards:
  def view(info: SystemInfo): HtmlElement =
    val h = info.history
    val times = h.map(_.at)
    // Charts are scaled to what was used, with some room above, so changes are visible.
    def roomy(values: List[Double], least: Double) = (values.maxOption.getOrElse(0.0) * 1.25).max(least)
    val cpuTop  = roomy(h.flatMap(s => List(s.cpu, s.systemCpu)), 0.05).min(1.0)
    val heapTop = roomy(h.map(_.heapUsed.toDouble), 1.0).max(info.heapCommitted.toDouble)
    val threadTop = roomy(h.map(_.threads.toDouble), 1.0).ceil
    val diskUsed = 1 - info.diskFree.toDouble / info.diskTotal.max(1)
    val heapShare = info.heapUsed.toDouble / info.heapMax.max(1)
    div(
      cls := "resources",
      card(
        "CPU", Format.percent(info.current.cpu), "of all cores, this server", None,
        div(cls := "legend",
          span(cls := "key key-line"), "this server",
          span(cls := "key key-dash"), "whole machine"),
        Chart.lines(List(Chart.Series(h.map(_.cpu), "line", "server"),
          Chart.Series(h.map(_.systemCpu), "line faint", "machine")), cpuTop, times, Format.percent(_), info.now),
        s"Machine ${Format.percent(info.current.systemCpu)} of ${Format.plural(info.cpus, "core")}" +
          (if info.loadAverage >= 0 then f", load ${info.loadAverage}%.2f" else "")
      ),
      card(
        "Memory", Format.bytes(info.heapUsed), s"heap of ${Format.bytes(info.heapMax)}",
        Option.when(heapShare >= 0.9)("high"),
        div(cls := "meter-row", WorkersCard.meter(info.heapUsed, info.heapMax),
          span(Format.percent(heapShare))),
        Chart.lines(List(Chart.Series(h.map(_.heapUsed.toDouble), "line", "heap")), heapTop, times,
          v => Format.bytes(v.toLong), info.now),
        s"Committed ${Format.bytes(info.heapCommitted)}, other ${Format.bytes(info.nonHeapUsed)}; " +
          s"machine ${Format.bytes(info.memoryFree)} free of ${Format.bytes(info.memoryTotal)}"
      ),
      card(
        "Threads", info.threads.toString, s"live, peak ${info.peakThreads}", None,
        div(cls := "legend", s"GC: ${info.gcCount} runs, ${Format.duration(info.gcMillis)}"),
        Chart.lines(List(Chart.Series(h.map(_.threads.toDouble), "line", "threads")), threadTop, times,
          v => v.round.toString, info.now),
        "Threads of the server process, workers and connections included."
      ),
      div(
        cls := "card resource storage",
        Option.when(diskUsed >= 0.95)(cls := "high"),
        Option.when(diskUsed >= 0.85 && diskUsed < 0.95)(cls := "mid"),
        div(cls := "resource-title", "Storage"),
        div(cls := "resource-value", strong(Format.percent(diskUsed)), span("of the disk used")),
        div(cls := "meter-row", WorkersCard.meter(info.diskTotal - info.diskFree, info.diskTotal),
          span(Format.bytes(info.diskTotal))),
        dl(
          cls := "storage-facts",
          dt("Free"), dd(Format.bytes(info.diskFree)),
          dt("Job log"), dd(Format.bytes(info.dataBytes)),
          dt("Disk"), dd(Format.bytes(info.diskTotal))
        ),
        p(cls := "resource-foot",
          if diskUsed >= 0.95 then "Almost full: when the disk is full, new jobs can not be stored. " +
            "Free space on this machine or move the data directory."
          else "The job log is this server's data; the disk is shared with everything else on the machine.")
      )
    )

  private def card(title: String, value: String, caption: String, level: Option[String],
      extra: HtmlElement, chart: HtmlElement, foot: String): HtmlElement =
    div(
      cls := "card resource",
      level.map(l => cls := l),
      div(cls := "resource-title", title),
      div(cls := "resource-value", strong(value), span(caption)),
      extra,
      chart,
      p(cls := "resource-foot", foot)
    )
