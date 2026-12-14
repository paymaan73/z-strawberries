// Pretend outside services for the demos: an SMTP API, a payment API, price quotes and a
// Rails app. They live under /fake on this same server, so the demo needs nothing else.
package zstrawberries.examples

import zio.*
import zio.http.*
import zstrawberries.engine.AppDb

final class FakeWorld(
    charges: Ref[Map[String, String]],
    byKey: Ref[Map[String, String]], // idempotency key -> charge id
    railsCalls: Ref[Vector[String]],
    db: AppDb
):
  def routes: Routes[Any, Response] =
    Routes(
      Method.POST / "fake" / "smtp" -> handler { (req: Request) =>
        ZIO.sleep(20.millis).as(Response.json("""{"sent":true}"""))
      },
      // Charge returns a charge id; refund marks that charge refunded. A body ending in
      // " key=K" is idempotent, like Stripe's Idempotency-Key: the same key, the same charge.
      Method.POST / "fake" / "payments" / "charge" -> handler { (req: Request) =>
        for
          body <- req.body.asString.orDie
          key   = body.split(" key=", 2).lift(1)
          seen <- ZIO.foreach(key)(k => byKey.get.map(_.get(k))).map(_.flatten)
          id   <- seen.fold(Random.nextIntBetween(10000, 99999).map(n => s"ch_$n"))(ZIO.succeed(_))
          _    <- ZIO.when(seen.isEmpty)(charges.update(_ + (id -> s"charged ${body.split(" key=")(0)}")))
          _    <- ZIO.foreachDiscard(key)(k => byKey.update(_ + (k -> id)))
        yield Response.text(id)
      },
      Method.POST / "fake" / "payments" / "refund" -> handler { (req: Request) =>
        for
          id <- req.body.asString.orDie
          _  <- charges.update(_ + (id -> "refunded"))
        yield Response.text(s"refunded $id")
      },
      Method.GET / "fake" / "payments" -> handler(
        charges.get.map(all => Response.text(all.toList.sorted.mkString("\n")))
      ),
      Method.POST / "fake" / "quotes" / string("provider") -> handler {
        (provider: String, _: Request) =>
          Random.nextIntBetween(90, 110).map(price => Response.text(s"$provider:$price"))
      },
      // A Rails app's webhook endpoints: we only remember who called.
      Method.POST / "fake" / "rails" / string("action") -> handler {
        (action: String, req: Request) =>
          for
            body <- req.body.asString.orDie
            _    <- railsCalls.update(_ :+ s"$action $body")
          yield Response.json("""{"ok":true}""")
      },
      Method.GET / "fake" / "rails" -> handler(
        railsCalls.get.map(calls => Response.text(calls.mkString("\n")))
      ),
      // The rows in "your app's database" (H2), so you can watch a Stop remove them.
      Method.GET / "fake" / "app-db" / "users" -> handler(
        db.strings("SELECT name FROM demo_users ORDER BY name").orDie
          .map(names => Response.text(names.mkString("\n")))
      )
    )

object FakeWorld:
  def make(db: AppDb): UIO[FakeWorld] =
    for
      charges <- Ref.make(Map.empty[String, String])
      keys    <- Ref.make(Map.empty[String, String])
      calls   <- Ref.make(Vector.empty[String])
    yield FakeWorld(charges, keys, calls, db)
