// The pull worker protocol of one project (docs/workers.md): lease jobs of external queues,
// heartbeat, complete, fail or release (hand back) them, and list the workers. The bodies are read and written
// here (a completed job's result is any JSON, and a lost lease answers 409
// {"error":"lease_lost"}); ApiDocs describes these paths by hand.
package zstrawberries.api

import zio.*
import zio.http.*
import zio.json.*
import zstrawberries.engine.{Engine, Leases}
import zstrawberries.model.*

object WorkerRoutes:
  def routes(engine: Engine): Routes[Any, Response] =
    val leases = engine.leases
    Routes(
      Method.POST / "workers" / "lease" -> handler { (req: Request) =>
        read[LeaseRequest](req).flatMap {
          case Left(bad) => ZIO.succeed(bad)
          case Right(r) =>
            engine.queues.lease(r).fold(error, jobs => Response.json(LeaseResponse(jobs).toJson))
        }
      },
      Method.POST / "jobs" / string("id") / "heartbeat" -> handler { (id: String, req: Request) =>
        answer(req)((r: HeartbeatRequest) => leases.heartbeat(id, r))
      },
      Method.POST / "jobs" / string("id") / "complete" -> handler { (id: String, req: Request) =>
        answer(req)((r: CompleteRequest) => leases.complete(id, r))
      },
      Method.POST / "jobs" / string("id") / "fail" -> handler { (id: String, req: Request) =>
        answer(req)((r: FailRequest) => leases.fail(id, r))
      },
      Method.POST / "jobs" / string("id") / "release" -> handler { (id: String, req: Request) =>
        answer(req)((r: ReleaseRequest) => leases.release(id, r))
      },
      Method.GET / "workers" -> handler(leases.list.map(all => Response.json(all.toJson)))
    )

  private def answer[A: JsonDecoder, B: JsonEncoder](req: Request)(
      call: A => IO[Leases.Problem, B]): UIO[Response] =
    read[A](req).flatMap {
      case Left(bad) => ZIO.succeed(bad)
      case Right(a) =>
        call(a).fold({
          case Leases.Problem.Api(e)  => error(e)
          case Leases.Problem.Lost(l) => Response.json(l.toJson).status(Status.Conflict)
        }, b => Response.json(b.toJson))
    }

  private def read[A: JsonDecoder](req: Request): UIO[Either[Response, A]] =
    req.body.asString.orElseSucceed("").map(text =>
      text.fromJson[A].left.map(e => error(ApiError.BadRequest(s"the body can not be read: $e"))))

  private def error(e: ApiError): Response =
    val status = e match
      case _: ApiError.NotFound   => Status.NotFound
      case _: ApiError.BadRequest => Status.BadRequest
      case _: ApiError.Conflict   => Status.Conflict
      case _: ApiError.Rejected   => Status.TooManyRequests
      case _: ApiError.Invalid    => Status.UnprocessableEntity
    ProjectRoutes.error(status, e.message)
