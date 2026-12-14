// The bar at the top: the strawberry icon, the name, and the links to the pages.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*

object Header:
  private val menu = List(
    Page.Overview  -> "Overview",
    Page.Jobs      -> "Jobs",
    Page.Scheduled -> "Scheduled",
    Page.Topics    -> "Topics",
    Page.Enqueue   -> "Enqueue"
  )

  def view: HtmlElement =
    headerTag(
      cls := "top",
      a(cls := "brand", href := "#/", img(src := "/icon.svg", alt := ""), "z-strawberries"),
      navTag(menu.map((page, text) => menuLink(page, text))),
      a(cls := "docs", href := "/docs", target := "_blank", "API docs"),
      Option.when(Auth.signedIn)(button(cls := "button signout", onClick --> (_ => Auth.signOut()), "Sign out"))
    )

  // The link of the page we are on is highlighted. A job's page belongs to "Jobs".
  private def menuLink(page: Page, text: String): HtmlElement =
    Router.link(page, text, cls("active") <-- Router.page.map(current => menuOf(current) == page))

  private def menuOf(page: Page): Page =
    page match
      case Page.JobDetail(_) => Page.Jobs
      case other             => other
