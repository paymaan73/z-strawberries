// The current time as a Signal that changes every second (for "next run in 12 s").
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import scala.scalajs.js

object Clock:
  private def nowMillis: Long = js.Date.now().toLong

  val now: Signal[Long] = EventStream.periodic(1000).map(_ => nowMillis).startWith(nowMillis)
