// The bar at the top: the strawberry icon, the name, the links to the pages, whether
// live updates work, and the "New job" button.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*

object Header:
  private val menu = List(
    Page.Overview  -> "Overview",
    Page.Jobs()    -> "Jobs",
    Page.Scheduled -> "Scheduled",
    Page.Topics    -> "Topics"
  )

  def view: HtmlElement =
    headerTag(
      cls := "top",
      a(cls := "brand", href := "#/", img(src := "/icon.svg", alt := ""), "z-strawberries"),
      navTag(menu.map((page, text) => menuLink(page, text))),
      child <-- LiveEvents.connected.signal.map(live),
      a(cls := "docs", href := "/docs", target := "_blank", "API docs"),
      Router.link(Page.Enqueue, cls := "button primary new-job", "New job"),
      Option.when(Auth.signedIn)(button(cls := "button signout", onClick --> (_ => Auth.signOut()), "Sign out"))
    )

  private def live(state: Option[Boolean]): Node =
    state match
      case Some(true)  => span(cls := "live on", title := "This page updates by itself", "Live")
      case Some(false) => span(cls := "live off", title := "Lost the server; trying again", "Reconnecting")
      case None        => emptyNode

  // The link of the page we are on is highlighted. A job's page belongs to "Jobs".
  private def menuLink(page: Page, text: String): HtmlElement =
    Router.link(page, text, cls("active") <-- Router.page.map(current => menuOf(current) == page))

  private def menuOf(page: Page): Page =
    page match
      case Page.JobDetail(_) | Page.Jobs(_, _) => Page.Jobs()
      case Page.TopicDetail(_)                 => Page.Topics
      case other                               => other
