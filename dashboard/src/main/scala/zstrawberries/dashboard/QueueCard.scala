// One queue as a card: its limits in plain words, running and waiting jobs, the memory its
// waiting jobs use, the depth of every lane (partition), how many of its jobs are in each
// status, whether it is paused (with the button to pause or resume it) and a scaling hint
// when its workers can not keep up. Click: its jobs.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import org.scalajs.dom
import zstrawberries.model.*

object QueueCard:
  /** Fires after a pause or resume, so the page loads the queues again (no job event says so). */
  val changed: EventBus[Unit] = EventBus[Unit]()

  def pausedPill: HtmlElement = span(cls := "pill paused-pill", "Paused")

  /** The card and its head (title link, Pause button) stay while the rest follows the queue,
    * so a focused link or button keeps the focus. */
  def view(name: String, info: Signal[QueueInfo]): HtmlElement =
    val paused = info.map(_.paused).distinct
    val working = Var(false)
    div(
      cls := "card queue-card clickable",
      cls("paused") <-- paused,
      onClick --> (_ => Router.go(Page.Jobs(queue = name))),
      div(
        cls := "card-head",
        h2(Router.link(Page.Jobs(queue = name), title := s"Show the jobs of $name", name)),
        span(cls := "pill", text <-- info.map(i => sizeText(i.config))),
        child <-- paused.map(on => if on then QueueCard.pausedPill else emptyNode),
        button(
          cls := "button small queue-pause", disabled <-- working.signal,
          title <-- paused.map(on => if on then "Let its jobs start again"
            else "Start none of its jobs; running ones go on to their end, new ones wait"),
          text <-- paused.map(on => if on then "Resume" else "Pause"),
          onClick.stopPropagation.compose(_.sample(paused)) --> (on => toggle(name, !on, working))
        )
      ),
      children <-- info.map(content)
    )

  private def toggle(name: String, pause: Boolean, working: Var[Boolean]): Unit =
    val ok = !pause || dom.window.confirm(s"Pause queue $name? None of its jobs starts until " +
      "you resume it; running jobs go on to their end and new jobs wait.")
    if ok then
      working.set(true)
      ServerApi.pauseQueue(name, pause).foreach { reply =>
        working.set(false)
        reply match
          case Left(e)  => Toast.error(e)
          case Right(_) =>
            Toast.ok(if pause then s"Queue $name paused." else s"Queue $name resumed.")
            changed.emit(())
      }(unsafeWindowOwner)

  private def content(info: QueueInfo): List[HtmlElement] =
    val config = info.config
    List[Option[HtmlElement]](
      Some(p(cls := "muted small", settingsText(config))),
      Option.when(info.paused)(p(cls := "small paused-text",
        "Paused" + info.pausedSince.fold("")(t => s" since ${Format.stamp(t)}") +
          ": none of its jobs starts; new jobs wait.")),
      info.saturation.flatMap(_.hint).map(h =>
        p(cls := "notice warn small queue-hint", strong("Hint: "), h)),
      Option.when(info.stuck > 0)(p(cls := "notice warn small",
        strong(if info.stuck == 1 then "1 job is stuck" else s"${info.stuck} jobs are stuck"),
        ": no activity for longer than its limit. See ", Router.link(Page.Busy, "Busy"), ".")),
      Some(div(
        cls := "numbers",
        div(strong(info.running.toString), span("running")),
        div(strong(info.waiting.toString), span("waiting")),
        div(strong(info.config.partitions.toString), span(if config.partitions == 1 then "lane" else "lanes"))
      )),
      // Jobs a worker took from a lane and holds until the rate limit lets them start.
      Option.when(info.heldByRate > 0)(p(cls := "muted small",
        s"${info.heldByRate} of the waiting held by the rate limit")),
      // Jobs held aside while a host they call has an open circuit.
      Option.when(info.heldByCircuit > 0)(p(cls := "notice warn small",
        strong(s"${info.heldByCircuit} of the waiting held by an open circuit"), ": see ",
        Router.link(Page.Circuits, "Circuits"), ".")),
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
      config.maxPayloadKb.map(kb => s"payloads up to $kb KB"),
      config.maxRuntimeSeconds.map(s => s"runs at most ${Format.seconds(s)} in all"),
      config.stuckAfterSeconds.map(s => s"stuck after ${Format.seconds(s)} idle"),
      Option.when(config.hosts.nonEmpty)(s"calls ${config.hosts.mkString(", ")}")
    ).flatten.mkString(", ")

  // The payloads of the waiting jobs, against the queue's memory limit.
  private def memory(bytes: Long, mb: Int): HtmlElement =
    val limit = mb.toLong * 1024 * 1024
    div(
      cls := "queue-memory",
      p(cls := "small muted", s"memory: ${PayloadSize.describe(bytes)} of $mb MB"),
      WorkersCard.meter(bytes, limit)
    )

  // One bar per lane, only while jobs wait: a key always counts in one lane, so it shows
  // whether one key keeps a worker busy.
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
