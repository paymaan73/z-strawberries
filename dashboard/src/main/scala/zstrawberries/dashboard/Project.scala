// The project this dashboard shows. It is kept in the zs_project cookie, which the browser
// sends with every request (the live /events connection and backup downloads included), so
// every page talks to that project's queues, jobs and topics.
package zstrawberries.dashboard

import org.scalajs.dom
import scala.scalajs.js.URIUtils.{decodeURIComponent, encodeURIComponent}

object Project:
  private val cookieName = "zs_project"
  val builtIn = "default"

  def current: String =
    dom.document.cookie.split(';').map(_.trim)
      .collectFirst { case c if c.startsWith(s"$cookieName=") => decodeURIComponent(c.drop(cookieName.length + 1)) }
      .filter(n => n.nonEmpty && !n.contains('/'))
      .getOrElse(builtIn)

  /** Switches to another project and opens its overview. */
  def use(ref: String): Unit =
    dom.document.cookie = s"$cookieName=${encodeURIComponent(ref)}; path=/; max-age=31536000; SameSite=Strict"
    dom.window.location.hash = "#/"
    dom.window.location.reload()

  /** The project in the cookie may be gone (removed, or another server's): then the dashboard
    * would only get "not found" and look offline. Go back to the built-in project instead. */
  def checkExists(org: Either[String, zstrawberries.model.OrgInfo]): Unit =
    org match
      case Right(o) if current != builtIn && !o.projects.exists(_.name == current) =>
        Toast.error(s"Project $current does not exist on this server; showing $builtIn.")
        dom.window.setTimeout(() => use(builtIn), 1500)
      case _ => ()
