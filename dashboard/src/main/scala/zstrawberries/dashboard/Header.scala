// The bar at the top: the strawberry icon (in color while live updates work, grey when the
// server is out of reach), the name, the links to the pages, and the "New job" button.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*

object Header:
  private val menu = List(
    Page.Overview  -> "Overview",
    Page.Busy      -> "Busy",
    Page.Jobs()    -> "Jobs",
    Page.Scheduled -> "Scheduled",
    Page.Batches   -> "Batches",
    Page.Usage     -> "Usage",
    Page.Topics    -> "Topics",
    Page.Workers   -> "Workers",
    Page.Console   -> "Console",
    Page.Backups   -> "Backup",
    Page.Alerts    -> "Alerts",
    Page.Circuits  -> "Circuits",
    Page.Schemas   -> "Schemas",
    Page.Ask       -> "Ask"
  )

  def view: HtmlElement =
    headerTag(
      cls := "top",
      a(
        cls := "brand", href := "#/",
        img(
          src := "/icon.svg", alt := "",
          cls <-- LiveEvents.connected.signal.map(state => if state.contains(true) then "live" else "offline"),
          title <-- LiveEvents.connected.signal.map {
            case Some(true) => "Live: this page updates by itself"
            case _          => "Not connected to the server; trying again"
          }
        ),
        "z-strawberries",
        // The header keeps one live connection of its own, so the icon shows the
        // connection on every page.
        LiveEvents.watched --> Observer.empty
      ),
      switcher,
      // The Cluster page only where there is a cluster; Admin and Audit only for admins.
      navTag(children <-- ServerApi.org.map(_.toOption.exists(_.cluster)).startWith(false)
        .combineWith(SecurityApi.isAdmin).map { (cluster, admin) =>
          val withCluster =
            if cluster then menu.patch(2, List(Page.Cluster -> "Cluster"), 0) else menu
          val all = if admin then withCluster ++ List(Page.Admin -> "Admin", Page.Audit -> "Audit")
                    else withCluster
          all.map((page, text) => menuLink(page, text))
        }),
      a(cls := "docs", href := "/docs", target := "_blank", "API docs"),
      // New job, Import and Copy jobs belong to this button, so it shows where we are.
      Router.link(Page.Enqueue, cls := "button primary new-job", "New job",
        cls("active") <-- Router.page.map(current => menuOf(current) == Page.Enqueue),
        aria.current <-- Router.page.map(current => if menuOf(current) == Page.Enqueue then "page" else "false")),
      // Who is signed in, with which role in the organization.
      child.maybe <-- SecurityApi.me.map(_.filter(w => !w.open && w.authenticated).map(w =>
        span(cls := "whoami muted small", title := SecurityApi.grantsText(w.grants),
          w.name, w.orgRole.fold("")(r => s" (${r.toString.toLowerCase})")))),
      Option.when(Auth.signedIn)(button(cls := "button signout", onClick --> (_ => Auth.signOut()), "Sign out"))
    )

  // The project this dashboard shows, and a list to switch to another one.
  private def switcher: HtmlElement =
    val projects = ServerApi.org.map(_.toOption.toList.flatMap(_.projects.map(_.name))).startWith(Nil)
    div(
      cls := "project-switch",
      span(cls := "project-label", "Project"),
      select(
        aria.label := "Project",
        children <-- projects.map { refs =>
          (refs :+ Project.current).distinct.map(r => option(value := r, r, selected := (r == Project.current)))
        },
        onChange.mapToValue.filter(_ != Project.current) --> (ref => Project.use(ref))
      ),
      Router.link(Page.Projects, cls := "project-manage", title := "The organization and its projects", "Manage")
    )

  // The link of the page we are on is highlighted. A job's page belongs to "Jobs".
  private def menuLink(page: Page, text: String): HtmlElement =
    Router.link(page, text, cls("active") <-- Router.page.map(current => menuOf(current) == page),
      aria.current <-- Router.page.map(current => if menuOf(current) == page then "page" else "false"))

  private def menuOf(page: Page): Page =
    page match
      case Page.JobDetail(_) | Page.Jobs(_, _, _) => Page.Jobs()
      case Page.Batch(_)                       => Page.Batches
      case Page.TopicDetail(_)                 => Page.Topics
      case Page.SchemaDetail(_)                => Page.Schemas
      case Page.Worker(_)                      => Page.Workers
      case Page.Import(_, _) | Page.Migrate    => Page.Enqueue
      case other                               => other
