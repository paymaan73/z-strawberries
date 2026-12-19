// Signing in. With SSO on, the sign-in page offers the provider's button (the server runs
// the OpenID Connect login and sets an HttpOnly session cookie); an API key works too, kept in
// the zs_api_key cookie, which the browser sends with every request (/events included).
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import org.scalajs.dom
import scala.scalajs.js.URIUtils.encodeURIComponent
import zio.json.*
import zio.json.ast.Json

object Auth:
  private val cookieName = "zs_api_key"

  /** True after the server answered 401: the App then shows the sign-in form. */
  val needed: Var[Boolean] = Var(false)

  private def hasCookie(name: String): Boolean =
    dom.document.cookie.split(';').exists(_.trim.startsWith(s"$name="))

  /** Signed in with an API key, or with SSO (the session's CSRF cookie is readable). */
  def signedIn: Boolean = hasCookie(cookieName) || hasCookie("zs_csrf")

  def signIn(key: String): Unit =
    val secure = if dom.window.location.protocol == "https:" then "; Secure" else ""
    dom.document.cookie =
      s"$cookieName=${encodeURIComponent(key.trim)}; path=/; max-age=2592000; SameSite=Strict$secure"
    dom.window.location.reload()

  /** Forgets the key; an SSO session is ended on the server (on every node), and the
    * provider's own sign-out page opens when it has one. */
  def signOut(): Unit =
    dom.document.cookie = s"$cookieName=; path=/; max-age=0; SameSite=Strict"
    if !hasCookie("zs_csrf") then dom.window.location.reload()
    else
      Http.post[Json]("/auth/logout", "").foreach { answer =>
        val provider = answer.toOption.collect { case o: Json.Obj => o }
          .flatMap(_.get("logoutUrl")).collect { case Json.Str(u) => u }
        provider match
          case Some(url) => dom.window.location.assign(url)
          case None      => dom.window.location.reload()
      }(using unsafeWindowOwner)

  /** Where the SSO login starts; the dashboard comes back to the page it was on. */
  def ssoLink: String =
    val back = "/" + dom.window.location.hash
    s"/auth/login?return=${encodeURIComponent(back)}"

  def view: HtmlElement =
    val key = Var("")
    val config = SecurityApi.config.map(_.toOption).startWith(None)
    sectionTag(
      cls := "card signin",
      h2(cls := "signin-title", "Sign in"),
      child <-- config.map {
        case Some(c) if c.sso =>
          div(
            cls := "signin-sso",
            p("Sign in with your company account."),
            a(cls := "button primary sso-button", href := ssoLink,
              s"Sign in with ${if c.ssoName.nonEmpty then c.ssoName else "SSO"}"),
            p(cls := "muted small signin-or", "or use an API key")
          )
        case _ =>
          p(if signedIn then "This API key was not accepted. Try another one."
            else "This server needs an API key.")
      },
      form(
        onSubmit.preventDefault --> (_ => signIn(key.now())),
        input(
          typ := "password",
          placeholder := "API key",
          aria.label := "API key",
          controlled(value <-- key, onInput.mapToValue --> key)
        ),
        button(typ := "submit", cls := "button", "Sign in")
      )
    )
