// The whole dashboard: the header, then the page that the address (#/...) asks for.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*

object App:
  def view: HtmlElement =
    div(
      Header.view,
      mainTag(cls := "page", child <-- Router.page.map(render))
    )

  // A new page element is built each time the page changes. Its live streams start when it
  // is shown and stop when it is replaced, so a hidden page never talks to the server.
  private def render(page: Page): HtmlElement =
    page match
      case Page.Overview      => OverviewPage.view
      case Page.Jobs          => JobsPage.view
      case Page.JobDetail(id) => JobPage.view(id)
      case Page.Topics        => TopicsPage.view
      case Page.Scheduled     => ScheduledPage.view
      case Page.Enqueue       => EnqueuePage.view
