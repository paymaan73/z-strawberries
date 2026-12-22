// The navigation: a sidebar on the left with the pages in groups (Monitor, Reliability,
// Operate, Assistant, Admin), the project picker and the "New job" button. It can be folded
// to its icons (remembered in this browser). On a phone or a narrow window it is a drawer
// that a menu button in the top bar opens; it closes on a page change, Escape or a tap
// beside it. The strawberry is the live indicator: in color while live updates work, grey
// when the server is out of reach.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import org.scalajs.dom
import scala.scalajs.js

object Sidebar:
  private val storeKey = "zs.sidebar"

  /** Folded to its icons (wide screens only). */
  val collapsed: Var[Boolean] = Var(
    try dom.window.localStorage.getItem(storeKey) == "collapsed" catch case _: Throwable => false)

  /** The drawer is open (narrow screens only). */
  val drawerOpen: Var[Boolean] = Var(false)

  /** `badge`: a count shown next to the name (hidden at 0), like the open error groups. */
  private final case class Item(page: Page, text: String, icon: String,
      badge: Option[Signal[Int]] = None)
  private final case class Section(title: String, items: List[Item])

  // The Cluster page only where there is a cluster; Admin and Audit only for admins.
  private def sections(cluster: Boolean, admin: Boolean): List[Section] =
    List(
      Some(Section("Monitor", List(
        Item(Page.Overview, "Overview", "overview"),
        Item(Page.Busy, "Busy", "busy"),
        Item(Page.Jobs(), "Jobs", "jobs"),
        Item(Page.Scheduled, "Scheduled", "scheduled"),
        Item(Page.Batches, "Batches", "batches")))),
      Some(Section("Reliability", List(
        Item(Page.Errors(), "Errors", "errors", Some(ErrorsPage.openCount)),
        Item(Page.Alerts, "Alerts", "alerts"),
        Item(Page.Circuits, "Circuits", "circuits"),
        Item(Page.Schemas, "Schemas", "schemas")))),
      Some(Section("Operate", List(
        Some(Item(Page.Workers, "Workers", "workers")),
        Some(Item(Page.Usage, "Usage", "usage")),
        Some(Item(Page.Topics, "Topics", "topics")),
        Option.when(cluster)(Item(Page.Cluster, "Cluster", "cluster")),
        Some(Item(Page.Console, "Console", "console")),
        Some(Item(Page.Backups, "Backup", "backup"))).flatten)),
      Some(Section("Assistant", List(Item(Page.Ask, "Ask", "ask")))),
      Option.when(admin)(Section("Admin", List(
        Item(Page.Admin, "Access", "admin"),
        Item(Page.Audit, "Audit", "audit"))))
    ).flatten

  def toggleCollapsed(): Unit =
    val next = !collapsed.now()
    collapsed.set(next)
    try dom.window.localStorage.setItem(storeKey, if next then "collapsed" else "open")
    catch case _: Throwable => ()

  private def closeDrawer(): Unit = drawerOpen.set(false)

  private def openDrawer(): Unit =
    drawerOpen.set(true)
    // The focus goes into the drawer, to its close button.
    js.timers.setTimeout(30)(Option(dom.document.getElementById("sidebar-close"))
      .foreach(_.asInstanceOf[dom.HTMLElement].focus()))

  /** The bar above the page on narrow screens: menu button, name, New job. */
  def topbar: HtmlElement =
    headerTag(
      cls := "topbar",
      button(
        typ := "button", cls := "icon-button", idAttr := "menu-button",
        aria.label := "Open the menu", aria.controls := "sidebar",
        aria.expanded <-- drawerOpen.signal,
        onClick --> (_ => openDrawer()),
        Icons("menu")
      ),
      brand,
      Router.link(Page.Enqueue, cls := "button primary small topbar-new", aria.label := "New job",
        Icons("plus"), span(cls := "label", "New job"))
    )

  /** The dark layer behind the open drawer; a tap on it closes the drawer. */
  def backdrop: HtmlElement =
    div(cls := "backdrop", cls("show") <-- drawerOpen.signal, onClick --> (_ => closeDrawer()))

  def view: HtmlElement =
    htmlTag("aside")(
      idAttr := "sidebar",
      cls := "sidebar",
      cls("open") <-- drawerOpen.signal,
      aria.label := "Navigation",
      // A new page closes the drawer; so does Escape.
      Router.page --> (_ => closeDrawer()),
      documentEvents(_.onKeyDown).filter(e => e.key == "Escape" && drawerOpen.now()) --> { _ =>
        closeDrawer()
        Option(dom.document.getElementById("menu-button")).foreach(_.asInstanceOf[dom.HTMLElement].focus())
      },
      drawerOpen.signal --> (open => dom.document.body.classList.toggle("drawer-open", open)),
      div(
        cls := "sidebar-head",
        brand,
        button(
          typ := "button", cls := "icon-button collapse-button",
          aria.label <-- collapsed.signal.map(c => if c then "Expand the menu" else "Collapse the menu"),
          title <-- collapsed.signal.map(c => if c then "Expand the menu" else "Collapse the menu"),
          aria.expanded <-- collapsed.signal.map(!_),
          onClick --> (_ => toggleCollapsed()),
          child <-- collapsed.signal.map(c => Icons(if c then "expand" else "collapse"))
        ),
        button(
          typ := "button", cls := "icon-button close-button", idAttr := "sidebar-close",
          aria.label := "Close the menu", onClick --> (_ => closeDrawer()), Icons("close")
        )
      ),
      switcher,
      // New job, Import and Copy jobs belong to this button, so it shows where we are.
      Router.link(Page.Enqueue, cls := "button primary new-job",
        title <-- collapsed.signal.map(c => if c then "New job" else ""),
        cls("active") <-- Router.page.map(current => menuOf(current) == Page.Enqueue),
        aria.current <-- Router.page.map(current => if menuOf(current) == Page.Enqueue then "page" else "false"),
        Icons("plus"), span(cls := "label", "New job")),
      navTag(
        cls := "nav", aria.label := "Pages",
        children <-- ServerApi.org.map(_.toOption.exists(_.cluster)).startWith(false)
          .combineWith(SecurityApi.isAdmin).map((cluster, admin) =>
            sections(cluster, admin).map(sectionView))
      ),
      div(
        cls := "sidebar-foot",
        a(cls := "nav-link", href := "/docs", target := "_blank", rel := "noopener",
          title <-- collapsed.signal.map(c => if c then "API docs (opens a new tab)" else ""),
          Icons("docs"), span(cls := "label", "API docs"), Icons("external", "trail")),
        div(
          cls := "live-state", role := "status",
          cls <-- LiveEvents.connected.signal.map {
            case Some(true)  => "on"
            case Some(false) => "off"
            case None        => "wait"
          },
          span(cls := "status-dot"),
          span(cls := "label", text <-- LiveEvents.connected.signal.map {
            case Some(true)  => "Live updates on"
            case Some(false) => "Reconnecting..."
            case None        => "Connecting..."
          })
        ),
        // Who is signed in, with which role in the organization.
        child.maybe <-- SecurityApi.me.map(_.filter(w => !w.open && w.authenticated).map(w =>
          div(cls := "whoami", title := SecurityApi.grantsText(w.grants),
            span(cls := "avatar", w.name.take(1).toUpperCase),
            span(cls := "label", w.name, w.orgRole.fold("")(r => s" (${r.toString.toLowerCase})"))))),
        Option.when(Auth.signedIn)(button(typ := "button", cls := "nav-link signout",
          onClick --> (_ => Auth.signOut()), Icons("signout"), span(cls := "label", "Sign out")))
      )
    )

  private def brand: HtmlElement =
    a(
      cls := "brand", href := "#/",
      img(
        src := "/icon.svg", alt := "",
        cls <-- LiveEvents.connected.signal.map(state => if state.contains(false) then "offline" else "live"),
        title <-- LiveEvents.connected.signal.map {
          case Some(true) => "Live: this page updates by itself"
          case _          => "Not connected to the server; trying again"
        }
      ),
      span(cls := "brand-name", "z-strawberries")
    )

  private def sectionView(section: Section): HtmlElement =
    val id = s"nav-${section.title.toLowerCase}"
    div(
      cls := "nav-section",
      div(cls := "nav-section-title", idAttr := id, section.title),
      ul(aria.labelledBy := id, section.items.map(item => li(menuLink(item))))
    )

  // The project this dashboard shows, and a list to switch to another one.
  private def switcher: HtmlElement =
    val projects = ServerApi.org.map(_.toOption.toList.flatMap(_.projects.map(_.name))).startWith(Nil)
    div(
      cls := "project-switch",
      label(cls := "project-label", forId := "project-select", "Project"),
      div(
        cls := "project-row",
        select(
          idAttr := "project-select",
          children <-- projects.map { refs =>
            (refs :+ Project.current).distinct.map(r => option(value := r, r, selected := (r == Project.current)))
          },
          onChange.mapToValue.filter(_ != Project.current) --> (ref => Project.use(ref))
        ),
        Router.link(Page.Projects, cls := "project-manage", title := "The organization and its projects", "Manage")
      ),
      // Folded: only the folder icon, a link to the projects.
      Router.link(Page.Projects, cls := "project-icon", title := s"Project ${Project.current}: manage projects",
        aria.label := s"Project ${Project.current}: manage projects", Icons("projects"))
    )

  // The link of the page we are on is highlighted. A job's page belongs to "Jobs".
  private def menuLink(item: Item): HtmlElement =
    val active = Router.page.map(current => menuOf(current) == item.page)
    Router.link(item.page,
      cls := "nav-link",
      cls("active") <-- active,
      aria.current <-- active.map(on => if on then "page" else "false"),
      title <-- collapsed.signal.combineWith(item.badge.getOrElse(Val(0))).map((c, n) =>
        if !c then "" else if n > 0 then s"${item.text} ($n open)" else item.text),
      Icons(item.icon), span(cls := "label", item.text),
      item.badge.map(count =>
        child <-- count.map(n =>
          if n <= 0 then emptyNode
          else span(cls := "nav-badge", aria.label := s"$n open",
            if n > 99 then "99+" else n.toString))))

  private def menuOf(page: Page): Page =
    page match
      case Page.JobDetail(_) | Page.Jobs(_, _, _) => Page.Jobs()
      case Page.Batch(_)                       => Page.Batches
      case Page.TopicDetail(_)                 => Page.Topics
      case Page.SchemaDetail(_)                => Page.Schemas
      case Page.Errors(_) | Page.ErrorDetail(_) => Page.Errors()
      case Page.Worker(_)                      => Page.Workers
      case Page.Import(_, _) | Page.Migrate    => Page.Enqueue
      case other                               => other
