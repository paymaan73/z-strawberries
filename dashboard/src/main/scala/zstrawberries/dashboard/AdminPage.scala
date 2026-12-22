// Admin: who may do what. Named API keys (create one with a role for the organization or a
// project; its token is shown once, right after creating or rotating it; rotate; revoke), SSO
// users with grants or disabled, and the audit settings. Admins of the organization only.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import org.scalajs.dom
import zstrawberries.model.*

object AdminPage:
  private val roles = List("viewer", "operator", "admin", "worker")

  def view: HtmlElement =
    val reloads  = EventBus[Unit]()
    val reload   = () => reloads.emit(())
    val refresh  = EventStream.merge(EventStream.unit(), reloads.events)
    val keys     = Refresh.load(refresh)(SecurityApi.keys)
    val users    = Refresh.load(refresh)(SecurityApi.users)
    val settings = Refresh.load(refresh)(SecurityApi.settings)
    val projects =
      ServerApi.org.map(_.toOption.toList.flatMap(_.projects.map(_.name))).startWith(Nil)
    val shown    = Var(Option.empty[CreatedApiKey]) // a new token, until it is dismissed
    div(
      cls := "admin-page",
      h1("Admin"),
      p(cls := "lead", "Who may do what. Roles: viewer reads everything it can see, operator " +
        "also retries, stops, pauses and enqueues, admin also manages projects, queues, keys, " +
        "users and settings; worker only leases and runs the jobs of external queues (pull " +
        "workers) and reads nothing else. A role is for the whole organization or one project. " +
        "Every change here is in the audit log."),
      child.maybe <-- shown.signal.map(_.map(tokenBox(_, () => shown.set(None)))),
      sectionTag(
        cls := "card wide",
        div(cls := "card-head", h2("API keys"),
          span(cls := "muted small", "The server's own keys (ZSTRAWBERRIES_API_KEYS) are admin " +
            "keys and are not listed here.")),
        child <-- Loaded.view(keys)(list => keyTable(list, shown, reload)),
        newKeyForm(projects, shown, reload)
      ),
      sectionTag(
        cls := "card wide",
        div(cls := "card-head", h2("SSO users"),
          span(cls := "muted small", "Grants on top of ZSTRAWBERRIES_SSO_ROLES. Disabled users " +
            "can not sign in, and their sessions stop at once.")),
        child <-- Loaded.view(users)(list => userTable(list, reload)),
        userForm(projects, reload)
      ),
      sectionTag(
        cls := "card wide",
        h2("Audit settings"),
        child <-- Loaded.view(settings)(s => settingsForm(s, reload))
      )
    )

  private def tokenBox(c: CreatedApiKey, close: () => Unit): HtmlElement =
    div(
      cls := "notice token-box", role := "status",
      strong(s"Token of ${c.key.name} (${c.key.id})"),
      p("Copy it now: it is shown only this once. The server keeps only its hash."),
      div(cls := "token-row",
        code(cls := "token", c.token),
        button(typ := "button", cls := "button", "Copy", onClick --> (_ =>
          dom.window.navigator.clipboard.writeText(c.token)
          Toast.ok("Token copied"))),
        button(typ := "button", cls := "button", "Done", onClick --> (_ => close()))),
      c.key.previousValidUntil.map(t =>
        p(cls := "small", s"The old token works until ${Format.stamp(t)}."))
    )

  private def keyTable(list: List[ApiKeyInfo], shown: Var[Option[CreatedApiKey]],
      reload: () => Unit): HtmlElement =
    if list.isEmpty then p(cls := "empty", "No named keys yet. Create one below.")
    else
      table(
        cls := "admin-table",
        thead(tr(th("Name"), th("Key"), th("Grants"), th(cls := "opt", "Created"), th("State"),
          th("Actions"))),
        tbody(list.map { k =>
          val state =
            k.revokedAt.map(t => s"revoked ${Format.stamp(t)}")
              .orElse(k.expiresAt.map(t => s"expires ${Format.stamp(t)}")).getOrElse("active")
          tr(
            cls("revoked") := k.revokedAt.isDefined,
            td(strong(k.name)),
            td(code(k.prefix)),
            td(SecurityApi.grantsText(k.grants)),
            td(cls := "opt small", s"${Format.stamp(k.createdAt)} by ${k.createdBy}"),
            td(span(cls := (if k.revokedAt.isDefined then "badge status-failed"
                            else "badge status-succeeded"),
              state)),
            td(div(cls := "row-actions",
              Option.when(k.revokedAt.isEmpty)(List(
                button(typ := "button", cls := "button", "Rotate", onClick.flatMap { _ =>
                  val grace = dom.window.prompt(
                    s"Rotate ${k.name}: seconds the old token keeps working (0 = stop at once)",
                    "0")
                  Option(grace).flatMap(_.trim.toIntOption)
                    .fold(EventStream.empty)(g => SecurityApi.rotateKey(k.id, g))
                } --> {
                  case Left(e)  => Toast.error(e)
                  case Right(c) => shown.set(Some(c)); reload()
                }),
                button(typ := "button", cls := "button danger-outline", "Revoke",
                  onClick.flatMap { _ =>
                  if dom.window.confirm(s"Revoke ${k.name}? Clients using it stop working at once.")
                  then SecurityApi.revokeKey(k.id) else EventStream.empty
                } --> {
                  case Left(e)  => Toast.error(e)
                  case Right(_) => Toast.ok(s"${k.name} revoked"); reload()
                })
              ))
            ))
          )
        })
      )

  private def newKeyForm(projects: Signal[List[String]], shown: Var[Option[CreatedApiKey]],
      reload: () => Unit): HtmlElement =
    val name    = Var("")
    val role    = Var("viewer")
    val project = Var("")
    val days    = Var("")
    val sends   = EventBus[Unit]()
    form(
      cls := "inline-form admin-form",
      onSubmit.preventDefault.mapToUnit --> sends,
      Field("Name", "who or what uses it", Field.textBox(name, "ci-deploy")),
      Field("Role", "", roleChoice(role)),
      Field("Where", "", Field.choice(project, projects, "whole organization")),
      Field("Expires after", "days; empty: never", Field.number(days, "90")),
      button(typ := "submit", cls := "button primary", "Create key"),
      sends.events.flatMapSwitch { _ =>
        val grant = Grant(Role.parse(role.now()).getOrElse(Role.Viewer),
          Option(project.now()).filter(_.nonEmpty))
        SecurityApi.createKey(NewApiKey(name.now().trim, List(grant), days.now().trim.toIntOption))
      } --> {
        case Left(e) => Toast.error(e)
        case Right(c) =>
          shown.set(Some(c)); name.set(""); days.set(""); reload()
      }
    )

  private def roleChoice(role: Var[String]): HtmlElement =
    select(onChange.mapToValue --> role, roles.map(r => option(value := r, r)),
      value <-- role.signal)

  private def userTable(list: List[UserInfo], reload: () => Unit): HtmlElement =
    if list.isEmpty then
      p(cls := "empty", "No user has grants here; ZSTRAWBERRIES_SSO_ROLES decides alone.")
    else
      table(
        cls := "admin-table",
        thead(tr(th("Email"), th("Grants"), th("State"), th(cls := "opt", "Changed"),
          th("Actions"))),
        tbody(list.map { u =>
          tr(
            td(strong(u.email)),
            td(SecurityApi.grantsText(u.grants)),
            td(span(cls := (if u.disabled then "badge status-failed" else "badge status-succeeded"),
              if u.disabled then "disabled" else "active")),
            td(cls := "opt small",
              if u.updatedAt == 0 then "" else s"${Format.stamp(u.updatedAt)} by ${u.updatedBy}"),
            td(div(cls := "row-actions",
              button(typ := "button", cls := "button", if u.disabled then "Enable" else "Disable",
                onClick.flatMap(_ =>
                  SecurityApi.putUser(u.email, UserChange(u.grants, !u.disabled))) --> {
                  case Left(e)  => Toast.error(e)
                  case Right(_) => reload()
                }),
              button(typ := "button", cls := "button", "End sessions",
                onClick.flatMap(_ => SecurityApi.revokeSessions(u.email)) --> {
                  case Left(e)  => Toast.error(e)
                  case Right(_) => Toast.ok(s"Sessions of ${u.email} ended")
                }),
              button(typ := "button", cls := "button danger-outline", "Remove",
                onClick.flatMap(_ => SecurityApi.removeUser(u.email)) --> {
                  case Left(e)  => Toast.error(e)
                  case Right(_) => reload()
                })
            ))
          )
        })
      )

  private def userForm(projects: Signal[List[String]], reload: () => Unit): HtmlElement =
    val email   = Var("")
    val role    = Var("viewer")
    val project = Var("")
    val sends   = EventBus[Unit]()
    form(
      cls := "inline-form admin-form",
      onSubmit.preventDefault.mapToUnit --> sends,
      Field("Email", "as the provider sends it", Field.textBox(email, "ana@example.com")),
      Field("Role", "", roleChoice(role)),
      Field("Where", "", Field.choice(project, projects, "whole organization")),
      button(typ := "submit", cls := "button primary", "Give role"),
      sends.events.flatMapSwitch { _ =>
        val grant = Grant(Role.parse(role.now()).getOrElse(Role.Viewer),
          Option(project.now()).filter(_.nonEmpty))
        SecurityApi.putUser(email.now().trim, UserChange(List(grant)))
      } --> {
        case Left(e)  => Toast.error(e)
        case Right(u) =>
          Toast.ok(s"${u.email}: ${SecurityApi.grantsText(u.grants)}"); email.set(""); reload()
      }
    )

  private def settingsForm(s: SecuritySettings, reload: () => Unit): HtmlElement =
    val reads = Var(s.auditReads)
    val days  = Var(s.auditRetentionDays.toString)
    val max   = Var(s.auditMaxRecords.toString)
    val sends = EventBus[Unit]()
    form(
      cls := "inline-form admin-form",
      onSubmit.preventDefault.mapToUnit --> sends,
      label(cls := "field check",
        input(typ := "checkbox", checked <-- reads.signal, onClick.mapToChecked --> reads),
        span("Also audit reads (every GET; many records)")),
      Field("Keep records", "days", Field.number(days, "90")),
      Field("At most", "records", Field.number(max, "100000")),
      button(typ := "submit", cls := "button primary", "Save settings"),
      sends.events.flatMapSwitch(_ =>
        SecurityApi.putSettings(SecuritySettings(reads.now(),
          days.now().trim.toIntOption.getOrElse(s.auditRetentionDays),
          max.now().trim.toIntOption.getOrElse(s.auditMaxRecords)))) --> {
        case Left(e)  => Toast.error(e)
        case Right(_) => Toast.ok("Audit settings saved"); reload()
      }
    )
