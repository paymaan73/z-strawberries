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
    hashChanges.filter(h => !followProject(h)).map { h => refuseOtherProject(); h }
      .startWith(dom.window.location.hash).map(Page.fromHash)

  def go(page: Page): Unit = dom.window.location.hash = Page.address(page, Project.current)

  /** Changes the address without redrawing the page (for filters, so the search box
    * keeps its focus while the address stays shareable). */
  def replace(page: Page): Unit =
    dom.window.history.replaceState(null, "", Page.address(page, Project.current))

  /** A normal link to a page of the dashboard. */
  def link(page: Page, content: Modifier[HtmlElement]*): HtmlElement =
    a(href := Page.address(page, Project.current), content)

  /** A project named in the address wins over the one in the cookie: the dashboard switches
    * to it and loads again. True when it does (then nothing else should be shown). */
  def followProject(hash: String): Boolean =
    Page.projectOf(hash).filter(_ != Project.current).exists(Project.switchTo)

  /** An address with a project the dashboard did not switch to (a name that is not valid,
    * or one it already tried): say so, and take it out of the address. */
  def refuseOtherProject(): Unit =
    Page.projectOf(dom.window.location.hash).filter(_ != Project.current).foreach { name =>
      Toast.error(s"Project $name does not exist; showing ${Project.current}.")
      dom.window.history.replaceState(null, "", Page.address(Page.fromHash(dom.window.location.hash), Project.current))
    }
