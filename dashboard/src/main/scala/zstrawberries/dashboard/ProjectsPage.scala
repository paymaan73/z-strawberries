// The organization and its projects: every project with its queues, jobs and (in a cluster)
// the node leading it, switching the dashboard to a project, creating projects with their
// queues, changing a project's queues, and removing projects. The organization itself is set
// when the server is built or started (ZSTRAWBERRIES_ORG) and is not changed here.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import org.scalajs.dom
import zstrawberries.model.*

object ProjectsPage:
  def view: HtmlElement =
    val reloads = EventBus[Unit]()
    val org     = Refresh.load(EventStream.merge(EventStream.unit(), reloads.events,
                    EventStream.periodic(10000).drop(1).mapToUnit))(ServerApi.org)
    val reload  = () => reloads.emit(())
    div(
      cls := "projects-page",
      // Updated in place every 10 s: rows are keyed by project, so an open queue editor and
      // the focus stay. The new project form is outside, so what is typed there stays too.
      child <-- Loaded.live(org) { o =>
        div(
          div(
            cls := "pj-head",
            div(
              h1("Projects"),
              p(cls := "lead", text <-- o.map(x =>
                s"Organization ${x.title}${if x.title == x.name then "" else s" (${x.name})"}, " +
                  s"${if x.cluster then "a cluster" else "a single server"}. " +
                  "Every project has its own queues, workers, memory, jobs, topics and backups" +
                  (if x.cluster then ", and its own leader node. " else ". ") +
                  "The job handlers are the server's code and every project can use them."))
            ),
            div(cls := "pj-current", span(cls := "muted small", "This dashboard shows"), strong(Project.current))
          ),
          sectionTag(
            cls := "card pj-org",
            div(cls := "pj-org-head", div(h2("Projects"),
              span(cls := "pill", text <-- o.map(x => Format.plural(x.projects.size, "project"))))),
            div(cls := "pj-projects", children <-- o.map(_.projects).split(_.name)((name, _, p) => projectRow(name, p, reload)))
          )
        )
      },
      div(cls := "pj-forms one", newProjectForm(reload)),
      // Webhook signing secrets are for admins (docs/rails.md).
      child <-- SecurityApi.isAdmin.map(admin => if admin then WebhookSecretsCard.view else emptyNode)
    )

  private def projectRow(name: String, info: Signal[ProjectInfo], reload: () => Unit): HtmlElement =
    val editing = Var(false)
    val here    = name == Project.current
    var latest  = Option.empty[ProjectInfo] // for the remove prompt's job count
    div(
      cls := "pj-project",
      cls("current") := here,
      info --> (p => latest = Some(p)),
      div(
        cls := "pj-project-main",
        div(
          cls := "pj-name",
          strong(text <-- info.map(_.title)),
          span(cls := "muted mono small", name),
          Option.when(here)(span(cls := "pj-badge", "shown now")),
          child.maybe <-- info.map(p => Option.when(p.builtIn)(span(cls := "pj-badge plain", "queues from the server's code"))),
          child.maybe <-- info.map(_.leader.map(n => span(cls := "pj-badge plain", s"leader: $n")))
        ),
        div(
          cls := "pj-stats",
          stat(info.map(_.jobs), "jobs"), stat(info.map(_.unfinished), "unfinished"), stat(info.map(_.running), "running"),
          stat(info.map(_.queues.size), info.map(n => if n.queues.size == 1 then "queue" else "queues"))
        ),
        div(
          cls := "pj-actions",
          // "Open" on every other project; this one is already shown.
          if here then span(cls := "muted small", "Shown now")
          else button(cls := "button primary", "Open", aria.label := s"Open project $name", onClick --> (_ => Project.use(name))),
          child.maybe <-- info.map(_.builtIn).distinct.map(builtIn => Option.when(!builtIn)(
            div(cls := "pj-actions",
              button(cls := "button", child.text <-- editing.signal.map(if _ then "Close" else "Queues"),
                onClick --> (_ => editing.update(!_))),
              button(cls := "button danger-outline", "Remove", onClick.flatMap { _ =>
                val jobs  = latest.fold(0)(_.jobs)
                val typed = dom.window.prompt(
                  s"This removes project $name with all its $jobs jobs, its topics and its log. " +
                    s"Type $name to remove it.", "")
                if typed == name then ServerApi.deleteProject(name) else EventStream.empty
              } --> {
                case Left(error) => Toast.error(error)
                case Right(ack)  => Toast.ok(ack.message); reload()
              }))
          ))
        )
      ),
      div(cls := "pj-queues", children <-- info.map(p =>
        if p.queues.isEmpty then List(span(cls := "muted small", "No queues."))
        else p.queues.map(q => span(cls := "pj-queue", q.name, span(cls := "muted", " " + QueueRow.summary(q)))))),
      // The editor starts from the queues as they are when it opens.
      child.maybe <-- editing.signal.distinct.withCurrentValueOf(info).map((open, p) =>
        Option.when(open)(queueEditor(p, () => { editing.set(false); reload() })))
    )

  private def stat(n: Signal[Int], label: String): HtmlElement = stat(n, Val(label))

  private def stat(n: Signal[Int], label: Signal[String]): HtmlElement =
    div(cls := "pj-stat", strong(text <-- n.map(_.toString)), span(text <-- label))

  // A project's queues, changed together: saved at once into the running project.
  private def queueEditor(p: ProjectInfo, reload: () => Unit): HtmlElement =
    val rows  = Var(p.queues.map(QueueRow.of))
    val saves = EventBus[Unit]()
    div(
      cls := "pj-editor",
      QueueRow.editor(rows),
      div(
        cls := "pj-editor-foot",
        span(cls := "muted small", "Saving applies at once, without a restart: running jobs " +
          "go on with the settings they started with, the next jobs get the new ones. A queue " +
          "with unfinished jobs can not be removed: pause it and let it empty first."),
        button(cls := "button primary", "Save queues", onClick.mapToUnit --> saves)
      ),
      saves.events.flatMapSwitch { _ =>
        QueueRow.configs(rows.now()) match
          case Left(problem) => EventStream.fromValue(Left(problem))
          case Right(queues) => ServerApi.changeProject(p.name, ProjectChange(None, Some(queues)))
      } --> {
        case Left(error) => Toast.error(error)
        case Right(info) => Toast.ok(s"Queues of ${info.name} saved"); reload()
      }
    )

  private def newProjectForm(reload: () => Unit): HtmlElement =
    val name  = Var("")
    val title = Var("")
    val rows  = Var(List(QueueRow.blank("default")))
    val sends = EventBus[Unit]()
    form(
      cls := "card pj-form",
      onSubmit.preventDefault.mapToUnit --> sends,
      h2("New project"),
      p(cls := "muted small", "A project starts at once with its own workers and memory. Its jobs, topics and backups are its own."),
      div(
        cls := "pj-form-row",
        Field("Name", "lowercase letters, digits and -", Field.textBox(name, "shop")),
        Field("Title", "shown in the dashboard", Field.textBox(title, "Web shop"))
      ),
      h3("Queues"),
      QueueRow.editor(rows),
      button(typ := "submit", cls := "button primary", "Create project"),
      sends.events.flatMapSwitch { _ =>
        QueueRow.configs(rows.now()) match
          case Left(problem) => EventStream.fromValue(Left(problem))
          case Right(queues) =>
            ServerApi.createProject(NewProject(name.now().trim, Option(title.now().trim).filter(_.nonEmpty), queues))
      } --> {
        case Left(error) => Toast.error(error)
        case Right(p) =>
          Toast.ok(s"Project ${p.name} created. Open it to enqueue its first jobs.")
          name.set(""); title.set(""); rows.set(List(QueueRow.blank("default"))); reload()
      }
    )

/** One queue in the editor, as the user types it. `base` keeps what the editor does not show. */
final case class QueueRow(key: Int, name: String, lanes: String, attempts: String, timeout: String,
    capacity: String, strategy: String, base: Option[QueueConfig], rateJobs: String = "", ratePer: String = "",
    maxKb: String = "", memoryMb: String = "", maxRuntime: String = "", stuckAfter: String = "",
    external: Boolean = false)

object QueueRow:
  private var next = 0
  private def key(): Int = { next += 1; next }

  def blank(name: String = ""): QueueRow = QueueRow(key(), name, "1", "3", "300", "", "BackPressure", None)

  def of(q: QueueConfig): QueueRow =
    QueueRow(key(), q.name, q.partitions.toString, q.maxAttempts.toString, q.timeoutSeconds.toString,
      q.capacity.fold("")(_.toString), q.strategy.toString, Some(q),
      q.rateLimit.fold("")(_.jobs.toString), q.rateLimit.fold("")(_.perSeconds.toString),
      q.maxPayloadKb.fold("")(_.toString), q.memoryMb.fold("")(_.toString),
      q.maxRuntimeSeconds.fold("")(_.toString), q.stuckAfterSeconds.fold("")(_.toString),
      q.external)

  /** "2 lanes, 100 a minute, payloads up to 64 KB, 256 MB": for the list of a project's queues. */
  def summary(q: QueueConfig): String =
    ((if q.external then "external (pull workers)" else Format.plural(q.partitions, "lane")) :: List(
      q.rateLimit.map(_.describe),
      q.maxPayloadKb.map(kb => s"payloads up to $kb KB"),
      q.memoryMb.map(mb => s"$mb MB"),
      q.maxRuntimeSeconds.map(s => s"runs at most ${Format.span(s * 1000)}"),
      q.stuckAfterSeconds.map(s => s"stuck after ${Format.span(s * 1000)}")
    ).flatten).mkString(", ")

  def configs(rows: List[QueueRow]): Either[String, List[QueueConfig]] =
    rows.filter(_.name.trim.nonEmpty).foldLeft[Either[String, List[QueueConfig]]](Right(Nil)) { (done, r) =>
      def num(text: String, what: String) =
        text.trim.toIntOption.filter(_ > 0).toRight(s"Queue ${r.name}: $what must be a number above 0.")
      def optional(text: String, what: String) =
        if text.trim.isEmpty then Right(None) else num(text, what).map(Some(_))
      for
        list     <- done
        lanes    <- num(r.lanes, "lanes")
        attempts <- num(r.attempts, "attempts")
        timeout  <- num(r.timeout, "timeout")
        capacity <- if r.capacity.trim.isEmpty then Right(None) else num(r.capacity, "limit").map(Some(_))
        rate     <- (r.rateJobs.trim, r.ratePer.trim) match
          case ("", "") => Right(None)
          case ("", _) | (_, "") =>
            Left(s"Queue ${r.name}: a rate limit needs both numbers, jobs and seconds (for example 100 per 60 s).")
          case _ =>
            for
              jobs <- num(r.rateJobs, "the jobs of the rate limit")
              per  <- num(r.ratePer, "the seconds of the rate limit")
            yield Some(RateLimit(jobs, per.toLong))
        maxKb    <- if r.maxKb.trim.isEmpty then Right(None) else num(r.maxKb, "max payload").map(Some(_))
        memory   <- if r.memoryMb.trim.isEmpty then Right(None) else num(r.memoryMb, "memory").map(Some(_))
        runtime  <- optional(r.maxRuntime, "runtime limit")
        stuck    <- optional(r.stuckAfter, "stuck after")
      yield
        val base = r.base.getOrElse(QueueConfig(r.name, None, FullStrategy.BackPressure, 1, 3, 1000, 300))
        list :+ base.copy(name = r.name.trim, partitions = lanes, maxAttempts = attempts,
          timeoutSeconds = timeout.toLong, capacity = capacity,
          strategy = FullStrategy.values.find(_.toString == r.strategy).getOrElse(FullStrategy.BackPressure),
          rateLimit = rate, maxPayloadKb = maxKb, memoryMb = memory,
          maxRuntimeSeconds = runtime.map(_.toLong), stuckAfterSeconds = stuck.map(_.toLong),
          external = r.external)
    }

  // What happens when a queue with a limit is full, in words (as on the queue cards).
  private def whenFull(s: FullStrategy): String =
    s match
      case FullStrategy.BackPressure => "senders wait"
      case FullStrategy.Dropping     => "drop new jobs"
      case FullStrategy.Sliding      => "drop the oldest"

  def editor(rows: Var[List[QueueRow]]): HtmlElement =
    def cell(r: QueueRow, get: QueueRow => String, set: (QueueRow, String) => QueueRow, hint: String, kind: String,
        caption: String) =
      td(dataAttr("label") := caption, input(typ := kind, placeholder := hint, aria.label := caption, value := get(r),
        onInput.mapToValue --> (v => rows.update(_.map(x => if x.key == r.key then set(x, v) else x)))))
    div(
      cls := "pj-qtable",
      table(
        cls := "stack-table",
        thead(tr(th("Queue"), th("Lanes"), th("Attempts"), th("Timeout (s)"), th("Limit"), th("When full"), th(""))),
        // One body per queue: its main settings, and under them its limits.
        children <-- rows.signal.split(_.key) { (_, r, _) =>
          def limit(get: QueueRow => String, set: (QueueRow, String) => QueueRow, caption: String, hint: String,
              unit: String) =
            label(cls := "pj-limit",
              span(cls := "pj-limit-name", caption),
              input(typ := "number", minAttr := "1", placeholder := hint, value := get(r),
                onInput.mapToValue --> (v => rows.update(_.map(x => if x.key == r.key then set(x, v) else x)))),
              span(cls := "muted small", unit))
          tbody(
            cls := "pj-queue-rows",
            tr(
              cell(r, _.name, (x, v) => x.copy(name = v), "queue name", "text", "Queue"),
              cell(r, _.lanes, (x, v) => x.copy(lanes = v), "lanes", "number", "Lanes"),
              cell(r, _.attempts, (x, v) => x.copy(attempts = v), "attempts", "number", "Attempts"),
              cell(r, _.timeout, (x, v) => x.copy(timeout = v), "timeout in seconds", "number", "Timeout (s)"),
              cell(r, _.capacity, (x, v) => x.copy(capacity = v), "no limit", "number", "Limit"),
              td(dataAttr("label") := "When full", select(aria.label := "When full",
                FullStrategy.values.toList.map(s => option(value := s.toString, whenFull(s), selected := (s.toString == r.strategy))),
                onChange.mapToValue --> (v => rows.update(_.map(x => if x.key == r.key then x.copy(strategy = v) else x))))),
              td(button(typ := "button", cls := "button link", "Remove",
                onClick --> (_ => rows.update(_.filterNot(_.key == r.key)))))
            ),
            tr(
              cls := "pj-limits",
              td(colSpan := 7, dataAttr("label") := "Limits (optional)",
                div(cls := "pj-limit-row",
                  label(cls := "pj-limit", role := "group",
                    span(cls := "pj-limit-name", "Rate limit"),
                    input(typ := "number", minAttr := "1", placeholder := "jobs", aria.label := "Rate limit: jobs",
                      value := r.rateJobs,
                      onInput.mapToValue --> (v => rows.update(_.map(x => if x.key == r.key then x.copy(rateJobs = v) else x)))),
                    span(cls := "muted small", "jobs per"),
                    input(typ := "number", minAttr := "1", placeholder := "seconds", aria.label := "Rate limit: seconds",
                      value := r.ratePer,
                      onInput.mapToValue --> (v => rows.update(_.map(x => if x.key == r.key then x.copy(ratePer = v) else x)))),
                    span(cls := "muted small", "s")),
                  limit(_.maxKb, (x, v) => x.copy(maxKb = v), "Max payload", "any size", "KB"),
                  limit(_.memoryMb, (x, v) => x.copy(memoryMb = v), "Memory for waiting jobs",
                    "no limit", "MB")),
                div(cls := "pj-limit-row",
                  limit(_.maxRuntime, (x, v) => x.copy(maxRuntime = v), "Runtime limit", "none",
                    "s, all attempts"),
                  limit(_.stuckAfter, (x, v) => x.copy(stuckAfter = v), "Stuck after", "never",
                    "s without activity"),
                  label(cls := "pj-limit pj-external",
                    title := "The server runs none of its jobs: workers outside it lease them " +
                      "over HTTP (Rails, Node, Python, PHP); see docs/workers.md",
                    input(typ := "checkbox", checked := r.external,
                      onChange.mapToChecked --> (on =>
                        rows.update(_.map(x => if x.key == r.key then x.copy(external = on) else x)))),
                    span(cls := "pj-limit-name", "External"),
                    span(cls := "muted small", "pull workers lease its jobs"))))
            )
          )
        }
      ),
      button(typ := "button", cls := "button", "Add a queue", onClick --> (_ => rows.update(_ :+ blank())))
    )
