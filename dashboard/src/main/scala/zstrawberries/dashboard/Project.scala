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
