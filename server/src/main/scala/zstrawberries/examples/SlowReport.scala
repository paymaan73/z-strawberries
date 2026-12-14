// slow_report: a long job (default 30 steps of 1 s) for stop / interrupt demos.
// Every step stores a report part; stop deletes them again, interrupt keeps them.
package zstrawberries.examples

import zio.*
import zstrawberries.engine.*

object SlowReport:
  val handler = JobHandler("slow_report", ctx =>
    val db    = ctx.tools.appDb
    val steps = ctx.paramOr("steps", "30").toInt
    val name  = ctx.paramOr("name", ctx.job.id.take(8))
    ZIO.foreachDiscard(1 to steps) { step =>
      val part = s"$name-part-$step"
      for
        _ <- ctx.sql(s"save $part")(
               db.execute("INSERT INTO report_parts (part) VALUES (?)", part)
             )(_ => db.execute("DELETE FROM report_parts WHERE part = ?", part).unit)
        _ <- ctx.progress(step * 100 / steps)
        _ <- ZIO.sleep(1.second)
      yield ()
    }
  )
