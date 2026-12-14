// Hash routing: the current page is a Signal that follows window.location.hash.
// Changing the hash (a link or Router.go) adds a browser history entry, so Back works.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import org.scalajs.dom

object Router:
  // The browser fires "hashchange" whenever the part after # changes.
  private val hashChanges: EventStream[String] =
    windowEvents(_.onHashChange).map(_ => dom.window.location.hash)

  /** The page to show now. It starts with the address the browser opened. */
  val page: Signal[Page] =
    hashChanges.startWith(dom.window.location.hash).map(Page.fromHash)

  def go(page: Page): Unit = dom.window.location.hash = Page.toHash(page)

  /** Changes the address without redrawing the page (for filters, so the search box
    * keeps its focus while the address stays shareable). */
  def replace(page: Page): Unit =
    dom.window.history.replaceState(null, "", Page.toHash(page))

  /** A normal link to a page of the dashboard. */
  def link(page: Page, content: Modifier[HtmlElement]*): HtmlElement =
    a(href := Page.toHash(page), content)
