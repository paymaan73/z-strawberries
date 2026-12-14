// A terminal in the browser: type the command line tool's commands (jobs, enqueue, stop,
// reschedule, topic ...) and see the same output. The server runs each line (POST
// /console); only the tool's commands run, never a shell. `watch` streams live events
// here in the page, `clear` empties the screen. Up and down walk the history (kept in the
// browser), Tab completes a command (when there is one to complete; otherwise it moves on
// as usual), Ctrl+C stops a watch, Ctrl+L clears. A job id in the output is a button: it
// runs `job ID`.
package zstrawberries.dashboard

import scala.scalajs.js
import com.raquo.laminar.api.L.*
import org.scalajs.dom
import zstrawberries.model.*

object ConsolePage:
  private enum State:
    case Running, Watching, Ok, Failed

  private final case class Entry(id: Int, line: String, output: Var[String], state: Var[State],
      note: Var[String] = Var(""))

  private val commands = List(
    "help", "queues", "jobs", "job", "stop", "interrupt", "delete", "reschedule", "run-now",
    "enqueue", "scheduled", "topics", "topic", "subscribe", "resubscribe", "unsubscribe",
    "publish", "handlers", "system", "cluster", "watch", "clear", "history"
  )

  private val examples = List(
    "help", "system", "queues", "jobs --limit 10", "jobs --status Failed", "scheduled", "topics",
    "enqueue billing bill_customer customer=sara amount=42.00 flaky=1 --idempotency-key order-1"
  )

  // The screen and the history live as long as the page is open, so leaving the console
  // and coming back keeps what was there.
  private val entries = Var(List.empty[Entry])
  private var counter = 0
  private val storeKey = "zs-console-history"
  private val history: Var[List[String]] = Var(
    Option(dom.window.localStorage.getItem(storeKey)).filter(_.nonEmpty)
      .map(_.split("\n").toList).getOrElse(Nil)
  )

  def view: HtmlElement =
    val typed  = Var("")
    val hint   = Var("")
    var cursor = -1 // the place in the history while walking it with the arrow keys
    val screen = div(cls := "console-screen")

    def scrollDown(): Unit =
      js.timers.setTimeout(0)(screen.ref.scrollTop = screen.ref.scrollHeight.toDouble)

    def run(raw: String): Unit =
      val line = raw.trim
      typed.set(""); hint.set(""); cursor = -1
      if line.nonEmpty then
        history.update(h => (line :: h.filterNot(_ == line)).take(100))
        dom.window.localStorage.setItem(storeKey, history.now().mkString("\n"))
      line.split("\\s+").toList.filter(_.nonEmpty) match
        case Nil            => ()
        case "clear" :: _   => entries.set(Nil)
        case "history" :: _ => add(line, history.now().reverse.zipWithIndex.map((c, i) => s"${i + 1}  $c").mkString("\n"), State.Ok)
        case "watch" :: rest if rest.size <= 1 =>
          stopWatches()
          add(line, s"watching ${rest.headOption.getOrElse("all jobs")} (Ctrl+C or Stop to end)\n", State.Watching)
        case _ => add(line, "", State.Running)
      scrollDown()

    def add(line: String, output: String, state: State): Unit =
      counter += 1
      entries.update(_ :+ Entry(counter, line, Var(output), Var(state)))

    def stopWatches(): Unit =
      entries.now().filter(_.state.now() == State.Watching).foreach(_.state.set(State.Ok))

    // The commands Tab can complete to: only while a first word is being typed.
    def completions: List[String] =
      val text = typed.now()
      if text.isEmpty || text.contains(' ') then Nil else commands.filter(_.startsWith(text))

    def complete(): Unit =
      completions match
        case one :: Nil => typed.set(one + " "); hint.set("")
        case Nil        => ()
        case many       =>
          val common = many.reduce((a, b) => a.zip(b).takeWhile(_ == _).map(_._1).mkString)
          typed.set(common); hint.set(many.mkString("   "))

    val field = input(
      cls := "console-input",
      autoFocus := true,
      spellCheck := false,
      autoComplete := "off",
      aria.label := "Command",
      placeholder := "type a command, for example: jobs --status Failed   (Tab completes, help lists all)",
      controlled(value <-- typed.signal, onInput.mapToValue --> typed),
      onKeyDown --> { e =>
        e.key match
          case "Enter" => run(typed.now())
          // Tab completes a command being typed; with nothing to complete it moves the
          // focus on, so the keyboard is never stuck in here.
          case "Tab" if !e.shiftKey && completions.nonEmpty => e.preventDefault(); complete()
          case "ArrowUp" =>
            e.preventDefault()
            val h = history.now()
            if cursor + 1 < h.size then { cursor += 1; typed.set(h(cursor)) }
          case "ArrowDown" =>
            e.preventDefault()
            if cursor > 0 then { cursor -= 1; typed.set(history.now()(cursor)) }
            else { cursor = -1; typed.set("") }
          case "c" if e.ctrlKey && dom.window.getSelection().toString.isEmpty =>
            e.preventDefault(); stopWatches(); typed.set("")
          case "l" if e.ctrlKey => e.preventDefault(); entries.set(Nil)
          case _ => ()
      }
    )

    div(
      cls := "console-page",
      div(
        cls := "page-head",
        div(
          h1("Console"),
          p(cls := "lead", "The command line tool in the browser. Every command runs on the server with ",
            "the same output as ", code("z-strawberries"), " in a terminal; nothing else can run here.")
        )
      ),
      div(
        cls := "console-examples",
        span(cls := "small muted", "Try: "),
        examples.map(ex => button(typ := "button", cls := "chip", ex, onClick --> (_ => { run(ex); field.ref.focus() })))
      ),
      div(
        cls := "console",
        onClick --> (_ => if dom.window.getSelection().toString.isEmpty then field.ref.focus()),
        screen.amend(
          child.maybe <-- entries.signal.map(es => Option.when(es.isEmpty)(
            div(cls := "console-welcome",
              "z-strawberries console. Type ", strong("help"), " for every command, ",
              strong("watch"), " for live events, ", strong("clear"), " to empty the screen.")
          )),
          children <-- entries.signal.split(_.id)((_, entry, _) => block(entry, run, scrollDown))
        ),
        div(
          cls := "console-prompt",
          span(cls := "console-sign", "zs>"),
          field
        ),
        child.maybe <-- hint.signal.map(h => Option.when(h.nonEmpty)(div(cls := "console-hint", h)))
      )
    )

  // One command and what it printed. A request starts when the block is shown; a watch
  // listens to live events while its state is Watching.
  private def block(e: Entry, run: String => Unit, scrollDown: () => Unit): HtmlElement =
    val words = e.line.split("\\s+").toList
    div(
      cls := "console-block",
      div(cls := "console-line",
        span(cls := "console-sign", "zs>"), " ", e.line,
        child.maybe <-- e.state.signal.map {
          case State.Watching =>
            Some(button(typ := "button", cls := "button tiny console-stop", "Stop", onClick --> (_ => e.state.set(State.Ok))))
          case State.Running => Some(span(cls := "console-busy", "running..."))
          case _             => None
        }
      ),
      pre(
        cls := "console-output",
        cls("failed") <-- e.state.signal.map(_ == State.Failed),
        children <-- e.output.signal.map(linked(_, run))
      ),
      child.maybe <-- e.note.signal.map(n => Option.when(n.nonEmpty)(div(cls := "console-note", n))),
      if e.state.now() == State.Running then
        ServerApi.console(e.line) --> { reply =>
          reply match
            case Right(r) if r.exitCode != 0 && r.output.startsWith("unknown command") =>
              // A typo: one line and a hint, not the whole usage text.
              e.output.set(r.output.linesIterator.nextOption().getOrElse(r.output))
              e.note.set(suggestion(words.headOption.getOrElse("")))
              e.state.set(State.Failed)
            case Right(r)  => e.output.set(r.output); e.state.set(if r.exitCode == 0 then State.Ok else State.Failed)
            case Left(err) => e.output.set(err); e.state.set(State.Failed)
          scrollDown()
        }
      else emptyMod,
      child.maybe <-- e.state.signal.map(_ == State.Watching).distinct.map(on =>
        Option.when(on) {
          val only = words.lift(1)
          span(LiveEvents.all.filter(ev => only.forall(ev.jobId.startsWith)) --> { ev =>
            e.output.update(_ + line(ev) + "\n")
            scrollDown()
          })
        })
    )

  // "did you mean jobs?" for a word close to a command.
  private def suggestion(word: String): String =
    val near = commands.map(c => c -> distance(word.toLowerCase, c)).sortBy(_._2).headOption
      .filter((c, d) => d <= 2 || c.startsWith(word.toLowerCase)).map(_._1)
    near.fold("Type help for all commands.")(c => s"Did you mean $c?  Type help for all commands.")

  // How many letters must change to turn one word into the other.
  private def distance(from: String, to: String): Int =
    var prev = (0 to to.length).toArray
    for i <- 1 to from.length do
      val cur = Array.fill(to.length + 1)(0)
      cur(0) = i
      for j <- 1 to to.length do
        val cost = if from.charAt(i - 1) == to.charAt(j - 1) then 0 else 1
        cur(j) = (prev(j) + 1).min(cur(j - 1) + 1).min(prev(j - 1) + cost)
      prev = cur
    prev(to.length)

  private def line(ev: TimelineEvent): String =
    s"${Format.clockMillis(ev.at)}  ${ev.jobId.take(8)}  ${ev.kind.toString.padTo(18, ' ')} ${ev.message}"

  // Job ids (full, or the first 8 characters the tables show) become links that run `job ID`.
  private val idPattern = "\\b[0-9a-f]{8}(?:-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})?\\b".r

  private def linked(text: String, run: String => Unit): List[Node] =
    var at    = 0
    val parts = List.newBuilder[Node]
    idPattern.findAllMatchIn(text).foreach { m =>
      if m.start > at then parts += span(text.substring(at, m.start))
      parts += button(typ := "button", cls := "console-id", title := s"run: job ${m.matched}", m.matched,
        onClick.preventDefault.stopPropagation --> (_ => run(s"job ${m.matched}")))
      at = m.end
    }
    if at < text.length then parts += span(text.substring(at))
    parts.result()
