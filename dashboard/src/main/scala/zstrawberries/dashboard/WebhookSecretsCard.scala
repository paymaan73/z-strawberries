// Webhook signing on the Projects page (admins): the secrets that sign the webhook calls of
// the project shown (X-ZS-Signature, docs/rails.md), each by its last 4 characters, with Add
// (a random secret, shown once) and Remove. Two at most: during a rotation every call is
// signed with both, so the app can move to the new one before the old one is removed.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import org.scalajs.dom
import zstrawberries.model.*

object WebhookSecretsCard:
  def view: HtmlElement =
    val reloads = EventBus[Unit]()
    val data = Refresh.load(EventStream.merge(EventStream.unit(), reloads.events))(
      ServerApi.webhookSecrets)
    val created = Var(Option.empty[CreatedWebhookSecret])
    sectionTag(
      cls := "card webhook-card",
      div(cls := "card-title-row",
        h2(cls := "card-title", s"Webhook signing for ${Project.current}"),
        span(cls := "card-hint", "Every webhook call carries X-ZS-Signature: v1=HMAC-SHA256 " +
          "of the timestamp and body, one per secret. Apps check it and refuse old timestamps.")),
      child <-- created.signal.map {
        case None => emptyNode
        case Some(c) =>
          div(cls := "notice warn", role := "status",
            strong("Copy the new secret now: it is not shown again. "),
            code(cls := "secret-value", c.secret),
            button(typ := "button", cls := "button small", "Done", onClick --> (_ => created.set(None))))
      },
      child <-- Loaded.view(data, 80) { w =>
        div(
          if w.secrets.isEmpty then
            p(cls := "muted",
              if w.fromEnvironment then "No secret of its own: the server's " +
                "ZSTRAWBERRIES_WEBHOOK_SECRET signs its calls."
              else "No secret: webhook calls are sent without a signature.")
          else
            htmlTag("table")(cls := "data-table",
              thead(tr(th("Secret"), th("Added"), th(""), th(span(cls := "sr-only", "Actions")))),
              tbody(w.secrets.map(sc => tr(
                td(code(s"...${sc.last4}")),
                td(cls := "muted", Format.stamp(sc.createdAt)),
                td(if sc.primary then span(cls := "pill", "newest") else emptyNode),
                td(cls := "row-end",
                  button(typ := "button", cls := "button small danger-outline", "Remove",
                    onClick --> { _ =>
                      if dom.window.confirm(s"Remove the secret ...${sc.last4}? Apps that " +
                        "check only it refuse the calls from now on.") then
                        ServerApi.removeWebhookSecret(sc.id).foreach {
                          case Left(e)  => Toast.error(e)
                          case Right(_) => Toast.ok("Secret removed."); reloads.emit(())
                        }(unsafeWindowOwner)
                    }))
              )))
            ),
          div(cls := "actions",
            button(typ := "button", cls := "button", disabled := w.secrets.size >= w.max,
              title := (if w.secrets.size >= w.max then "Remove the old secret first" else ""),
              Icons("key"), if w.secrets.isEmpty then "Add a secret" else "Add a secret (rotate)",
              onClick --> { _ =>
                ServerApi.addWebhookSecret(None).foreach {
                  case Left(e)  => Toast.error(e)
                  case Right(c) => created.set(Some(c)); reloads.emit(())
                }(unsafeWindowOwner)
              }))
        )
      }
    )
