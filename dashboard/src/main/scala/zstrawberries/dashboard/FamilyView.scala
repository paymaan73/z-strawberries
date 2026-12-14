// Links between jobs of a flow: the parent of this job, and its children. (The runs of a
// recurring job are its children too.)
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.Job

object FamilyView:
  def view(job: Job, kids: List[Job]): HtmlElement =
    div(
      job.parentId.map(parentId =>
        p(cls := "notice", "Part of a larger job: ", Router.link(Page.JobDetail(parentId), "open the parent job ", code(Format.shortId(parentId))))
      ),
      Option.when(kids.nonEmpty)(
        sectionTag(h2(s"Children (${kids.size})"), JobsTable.view(kids))
      )
    )
