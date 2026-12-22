// The whole dashboard: the header, then the page that the address (#/...) asks for.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import org.scalajs.dom

object App:
  def view: HtmlElement =
    div(
      cls := "shell",
      cls("collapsed") <-- Sidebar.collapsed.signal,
      // The first stop of the Tab key: straight to the page, past the navigation.
      a(cls := "skip-link", href := "#main", "Skip to the page",
        onClick.preventDefault --> (_ => Option(dom.document.getElementById("main"))
          .foreach(_.asInstanceOf[dom.HTMLElement].focus()))),
      // The browser tab and the history say which page this is.
      Router.page --> (page => dom.document.title = s"${title(page)} - z-strawberries"),
      // A project that is gone would leave every page empty and offline: fall back.
      ServerApi.org --> (Project.checkExists(_)),
      // The sidebar keeps one live connection of its own, so the strawberry shows the
      // connection on every page.
      LiveEvents.watched --> Observer.empty,
      Sidebar.topbar,
      Sidebar.view,
      Sidebar.backdrop,
      div(
        cls := "shell-main",
        Quiet.watch,
        Quiet.banner,
        // While the live connection is lost, say so on every page; it goes when it is back.
        // Not on the sign-in form: there the connection is refused on purpose.
        child.maybe <-- LiveEvents.connected.signal.combineWith(Auth.needed.signal)
          .map((state, signIn) => Option.when(state.contains(false) && !signIn)(
          div(cls := "offline-banner", role := "status",
            strong("Offline. "), "The server can not be reached; trying again. The numbers on this page may be old.")
        )),
        // After a 401 the sign-in form replaces the page, so the page stops calling the server.
        mainTag(cls := "page", idAttr := "main", tabIndex := -1,
          cls <-- Router.page.map(p => s"page-${pageClass(p)}"),
          child <-- Router.page.combineWith(Auth.needed.signal).map {
          case (_, true)     => Auth.view
          case (page, false) => render(page)
        })
      ),
      Toast.view
    )

  // A class per page, so a page can have its own width (the console and the overview are wider).
  private def pageClass(page: Page): String =
    page match
      case Page.Overview => "overview"
      case Page.Console  => "console"
      case _             => "default"

  // A new page element is built each time the page changes. Its live streams start when it
  // is shown and stop when it is replaced, so a hidden page never talks to the server.
  private def render(page: Page): HtmlElement =
    page match
      case Page.Overview      => OverviewPage.view
      case Page.Jobs(q, s, b) => JobsPage.view(q, s, b)
      case Page.JobDetail(id) => JobPage.view(id)
      case Page.Topics        => TopicsPage.view
      case Page.TopicDetail(n) => TopicPage.view(n)
      case Page.Scheduled     => ScheduledPage.view
      case Page.Enqueue       => EnqueuePage.view
      case Page.Console       => ConsolePage.view
      case Page.Backups       => BackupPage.view
      case Page.Projects      => ProjectsPage.view
      case Page.Workers       => WorkersPage.view(None)
      case Page.Worker(n)     => WorkersPage.view(Some(n))
      case Page.Import(h, q)  => ImportPage.view(h, q)
      case Page.Migrate       => MigratePage.view
      case Page.Batches       => BatchesPage.view
      case Page.Batch(id)     => BatchPage.view(id)
      case Page.Usage         => UsagePage.view
      case Page.Ask           => AskPage.view
      case Page.Busy          => BusyPage.view
      case Page.Cluster       => ClusterPage.view
      case Page.Alerts        => AlertsPage.view
      case Page.Circuits      => CircuitsPage.view
      case Page.Schemas       => SchemasPage.view
      case Page.SchemaDetail(h) => SchemasPage.detail(h)
      case Page.Errors(st)    => ErrorsPage.view(st)
      case Page.ErrorDetail(id) => ErrorsPage.detail(id)
      case Page.Admin         => AdminPage.view
      case Page.Audit         => AuditPage.view
      case Page.NotFound(a)   => notFound(a)

  private def title(page: Page): String =
    page match
      case Page.Overview       => "Overview"
      case Page.Jobs(_, _, _)  => "Jobs"
      case Page.JobDetail(id)  => s"Job ${Format.shortId(id)}"
      case Page.Topics         => "Topics"
      case Page.TopicDetail(n) => s"Topic $n"
      case Page.Scheduled      => "Scheduled"
      case Page.Enqueue        => "New job"
      case Page.Console        => "Console"
      case Page.Backups        => "Backup"
      case Page.Projects       => "Projects"
      case Page.Workers        => "Workers"
      case Page.Worker("")     => "New worker"
      case Page.Worker(n)      => s"Worker $n"
      case Page.Import(_, _)   => "Import jobs"
      case Page.Migrate        => "Copy jobs"
      case Page.Batches        => "Batches"
      case Page.Batch(id)      => s"Batch $id"
      case Page.Usage          => "Usage"
      case Page.Ask            => "Ask"
      case Page.Busy           => "Busy"
      case Page.Cluster        => "Cluster"
      case Page.Alerts         => "Alerts"
      case Page.Circuits       => "Circuits"
      case Page.Schemas        => "Schemas"
      case Page.SchemaDetail(h) => s"Schema $h"
      case Page.Errors(_)      => "Errors"
      case Page.ErrorDetail(id) => s"Error ${id.take(8)}"
      case Page.Admin          => "Admin"
      case Page.Audit          => "Audit"
      case Page.NotFound(_)    => "Page not found"

  // An address the dashboard does not know: say so, with the way to every page.
  private def notFound(address: String): HtmlElement =
    div(
      cls := "error-state", role := "alert",
      strong(cls := "error-title", s"No page at #/$address"),
      p("The address may be mistyped or come from an old bookmark. These are the pages:"),
      div(cls := "actions",
        List(Page.Overview -> "Overview", Page.Busy -> "Busy", Page.Jobs() -> "Jobs",
          Page.Scheduled -> "Scheduled", Page.Batches -> "Batches", Page.Usage -> "Usage",
          Page.Topics -> "Topics", Page.Workers -> "Workers", Page.Console -> "Console", Page.Backups -> "Backup", Page.Projects -> "Projects")
          .map((page, text) => Router.link(page, cls := "button", text)))
    )
