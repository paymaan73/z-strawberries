// The whole dashboard: the header, then the page that the address (#/...) asks for.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*

object App:
  def view: HtmlElement =
    div(
      Header.view,
      // While the live connection is lost, say so on every page; it goes when it is back.
      child.maybe <-- LiveEvents.connected.signal.map(state => Option.when(state.contains(false))(
        div(cls := "offline-banner", role := "status",
          strong("Offline. "), "The server can not be reached; trying again. The numbers on this page may be old.")
      )),
      // After a 401 the sign-in form replaces the page, so the page stops calling the server.
      mainTag(cls := "page", child <-- Router.page.combineWith(Auth.needed.signal).map {
        case (_, true)     => Auth.view
        case (page, false) => render(page)
      }),
      Toast.view
    )

  // A new page element is built each time the page changes. Its live streams start when it
  // is shown and stop when it is replaced, so a hidden page never talks to the server.
  private def render(page: Page): HtmlElement =
    page match
      case Page.Overview      => OverviewPage.view
      case Page.Jobs(q, s)    => JobsPage.view(q, s)
      case Page.JobDetail(id) => JobPage.view(id)
      case Page.Topics        => TopicsPage.view
      case Page.TopicDetail(n) => TopicPage.view(n)
      case Page.Scheduled     => ScheduledPage.view
      case Page.Enqueue       => EnqueuePage.view
      case Page.Console       => ConsolePage.view
      case Page.Backups       => BackupPage.view
      case Page.Projects      => ProjectsPage.view
      case Page.Workers       => WorkersPage.view
      case Page.Import(h, q)  => ImportPage.view(h, q)
      case Page.Migrate       => MigratePage.view
