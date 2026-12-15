// The project this dashboard shows. It is kept in the zs_project cookie, which the browser
// sends with every request (the live /events connection and backup downloads included), so
// every page talks to that project's queues, jobs and topics.
package zstrawberries.dashboard

import org.scalajs.dom
import scala.scalajs.js.URIUtils.{decodeURIComponent, encodeURIComponent}

object Project:
  private val cookieName = "zs_project"
  val builtIn = "default"

  /** The server's rule for a project name (Projects.namePattern). Every name from a cookie
    * or an address is checked with it, so the dashboard never switches to a name it would
    * then not use (that made a page reload forever). */
  def valid(name: String): Boolean = name.matches("[a-z0-9][a-z0-9-]{0,39}")

  // The name saved in the cookie, as it is (maybe not valid).
  private def saved: Option[String] =
    dom.document.cookie.split(';').map(_.trim)
      .collectFirst { case c if c.startsWith(s"$cookieName=") => decode(c.drop(cookieName.length + 1)) }

  /** "%zz" is not valid percent-encoding: then the text is used as it is. */
  def decode(text: String): String =
    try decodeURIComponent(text) catch case _: Throwable => text

  def current: String = saved.filter(valid).getOrElse(builtIn)

  /** A saved name that is not valid is removed, so it can not cause trouble later. */
  def forgetBadName(): Unit =
    if saved.exists(n => !valid(n)) then
      dom.document.cookie = s"$cookieName=; path=/; max-age=0; SameSite=Strict"

  /** Switches to another project and opens its overview. */
  def use(ref: String): Unit =
    remember(ref)
    dom.window.location.hash = "#/"
    dom.window.location.reload()

  /** Switches to another project and opens the same address in it (a shared link). The
    * target is noted for this tab: if after the reload the dashboard still does not show it,
    * it does not try again (no reload loop, whatever the address says). */
  def switchTo(ref: String): Boolean =
    val tried = Option(dom.window.sessionStorage.getItem(switching)).contains(ref)
    if !valid(ref) || tried then false
    else
      dom.window.sessionStorage.setItem(switching, ref)
      remember(ref)
      dom.window.location.reload()
      true

  private val switching = "zs-switching-to"

  /** Called once the dashboard is drawn: the switch (if any) is over. */
  def switched(): Unit = dom.window.sessionStorage.removeItem(switching)

  private def remember(ref: String): Unit =
    dom.document.cookie = s"$cookieName=${encodeURIComponent(ref)}; path=/; max-age=31536000; SameSite=Strict"

  /** The project in the cookie may be gone (removed, or another server's): then the dashboard
    * would only get "not found" and look offline. Go back to the built-in project instead. */
  def checkExists(org: Either[String, zstrawberries.model.OrgInfo]): Unit =
    org match
      case Right(o) if current != builtIn && !o.projects.exists(_.name == current) =>
        Toast.error(s"Project $current does not exist on this server; showing $builtIn.")
        dom.window.setTimeout(() => use(builtIn), 1500)
      case _ => ()
