// One queue as a card: its limits in plain words, running and waiting jobs, the memory its
// waiting jobs use, the depth of every lane (partition), and how many of its jobs are in each
// status. Click: its jobs.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.*

object QueueCard:
  /** The card (a link) stays while its content follows the queue, so it keeps the focus. */
  def view(name: String, info: Signal[QueueInfo]): HtmlElement =
    Router.link(
      Page.Jobs(queue = name),
      cls := "card queue-card",
      title := s"Show the jobs of $name",
      children <-- info.map(content)
    )

  private def content(info: QueueInfo): List[HtmlElement] =
    val config = info.config
    List[Option[HtmlElement]](
      Some(div(cls := "card-head", h2(config.name), span(cls := "pill", sizeText(config)))),
      Some(p(cls := "muted small", settingsText(config))),
      Some(div(
        cls := "numbers",
        div(strong(info.running.toString), span("running")),
        div(strong(info.waiting.toString), span("waiting")),
        div(strong(info.config.partitions.toString), span(if config.partitions == 1 then "lane" else "lanes"))
      )),
      // Jobs a worker took from a lane and holds until the rate limit lets them start.
      Option.when(info.heldByRate > 0)(p(cls := "muted small",
        s"${info.heldByRate} of the waiting held by the rate limit")),
      config.memoryMb.map(mb => memory(info.waitingBytes, mb)),
      Option.when(config.partitions > 1 && info.waiting > 0)(lanes(info.lanes)),
      Option.when(config.retry.nonEmpty)(
        div(cls := "rules small", strong("Retry rules"), config.retry.map(r => div(RetryRule.describe(r))))),
      Some(counts(info.counts))
    ).flatten

  private def sizeText(config: QueueConfig): String =
    config.capacity.fold("no limit")(n => s"max $n waiting")

  // What happens when a bounded queue is full, in words a reader does not need to look up.
  private def whenFull(strategy: FullStrategy): String =
    strategy match
      case FullStrategy.BackPressure => "when full, senders wait"
      case FullStrategy.Dropping     => "when full, new jobs are dropped"
      case FullStrategy.Sliding      => "when full, the oldest job is dropped"

  private def settingsText(config: QueueConfig): String =
    List(
      Option.when(config.capacity.isDefined)(whenFull(config.strategy)),
      Some(if config.maxAttempts == 1 then "no retries" else s"up to ${config.maxAttempts} attempts"),
      Some(s"timeout ${Format.seconds(config.timeoutSeconds.toLong)}"),
      config.keyField.map(field => s"ordered by $field"),
      config.rateLimit.map(r => s"at most ${r.describe}"),
      config.maxPayloadKb.map(kb => s"payloads up to $kb KB")
    ).flatten.mkString(", ")

  // The payloads of the waiting jobs, against the queue's memory limit.
  private def memory(bytes: Long, mb: Int): HtmlElement =
    val limit = mb.toLong * 1024 * 1024
    div(
      cls := "queue-memory",
      p(cls := "small muted", s"memory: ${PayloadSize.describe(bytes)} of $mb MB"),
      WorkersCard.meter(bytes, limit)
    )

  // One bar per lane, only while jobs wait: it shows whether one key keeps a lane busy.
  private def lanes(depths: List[Int]): HtmlElement =
    val top = (10 :: depths).max
    div(
      p(cls := "small muted", "waiting per lane"),
      div(
        cls := "lanes",
        depths.zipWithIndex.map { (depth, lane) =>
          div(
            cls := "lane",
            title := s"lane $lane: $depth waiting",
            div(cls := "lane-bar", div(cls := "lane-fill", height := s"${depth * 100 / top}%")),
            span(depth.toString)
          )
        }
      )
    )

  // The statuses in their life order, only those with jobs.
  private def counts(byStatus: Map[String, Int]): HtmlElement =
    val shown = JobStatus.values.toList.map(_.toString).filter(byStatus.contains)
    if shown.isEmpty then p(cls := "muted small counts", "No jobs yet.")
    else
      div(cls := "counts", shown.map(s => span(Badge.named(s), " ", byStatus(s).toString)))
