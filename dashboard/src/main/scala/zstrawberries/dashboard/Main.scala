// The dashboard starts here: it draws the App into the <div id="app"> of index.html.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import org.scalajs.dom

object Main:
  def main(args: Array[String]): Unit =
    // A link with another project in it switches to that project first (and loads again).
    Project.forgetBadName()
    if !Router.followProject(dom.window.location.hash) then
      val container = dom.document.getElementById("app")
      container.textContent = "" // remove the "Loading the dashboard..." text
      render(container, App.view)
      Project.switched()
      Router.refuseOtherProject()
