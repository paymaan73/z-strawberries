// Signing in to a server that has API keys. The key is kept in the zs_api_key cookie, which
// the browser sends with every request to this server, the live /events connection included.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import org.scalajs.dom
import scala.scalajs.js.URIUtils.encodeURIComponent

object Auth:
  private val cookieName = "zs_api_key"

  /** True after the server answered 401: the App then shows the sign-in form. */
  val needed: Var[Boolean] = Var(false)

  def signedIn: Boolean = dom.document.cookie.split(';').exists(_.trim.startsWith(s"$cookieName="))

  def signIn(key: String): Unit =
    val secure = if dom.window.location.protocol == "https:" then "; Secure" else ""
    dom.document.cookie =
      s"$cookieName=${encodeURIComponent(key.trim)}; path=/; max-age=2592000; SameSite=Strict$secure"
    dom.window.location.reload()

  def signOut(): Unit =
    dom.document.cookie = s"$cookieName=; path=/; max-age=0; SameSite=Strict"
    dom.window.location.reload()

  def view: HtmlElement =
    val key = Var("")
    sectionTag(
      cls := "card signin",
      h2(cls := "signin-title", "Sign in"),
      p(if signedIn then "This API key was not accepted. Try another one."
        else "This server needs an API key."),
      form(
        onSubmit.preventDefault --> (_ => signIn(key.now())),
        input(
          typ := "password",
          placeholder := "API key",
          autoFocus := true,
          controlled(value <-- key, onInput.mapToValue --> key)
        ),
        button(typ := "submit", cls := "button primary", "Sign in")
      )
    )
