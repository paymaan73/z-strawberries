// import_users: inserts users into "your app's database", one ctx.sql per row. The undo of
// each insert is a delete, so a Stop removes exactly the rows this job inserted.
//
// A job can run again (after a crash, or a restore of a backup made while it ran), so it
// is written to be run twice: every row is a step (a second run skips the rows it saved)
// and the write is an upsert (a row written just before a crash is not written twice).
package zstrawberries.examples

import zio.*
import zstrawberries.engine.*

object ImportUsers:
  val handler = JobHandler("import_users", ctx =>
    val db    = ctx.tools.appDb
    val count = ctx.paramOr("count", "5").toInt
    val pause = Duration.fromMillis(ctx.paramOr("delay_ms", "500").toLong)
    val batch = ctx.paramOr("batch", ctx.job.id.take(8))
    ZIO.foreachDiscard(1 to count) { i =>
      val name = s"$batch-user-$i"
      ctx.step(s"row $i") {
        for
          _ <- ctx.sql(s"insert $name")(
                 db.execute("MERGE INTO demo_users (name) KEY (name) VALUES (?)", name)
               )(_ => db.execute("DELETE FROM demo_users WHERE name = ?", name).unit)
          _ <- ctx.progress(i * 100 / count)
          _ <- ZIO.sleep(pause)
        yield i
      }
    }
  )
