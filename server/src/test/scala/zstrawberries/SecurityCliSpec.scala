// The access control commands of the command line tool against a real HTTP server: create a
// key (its token printed once), use it within its role, rotate and revoke it, read and verify
// the audit log, export it and verify the file offline.
package zstrawberries

import java.nio.file.Files
import zio.*
import zio.http.*
import zio.test.*
import zstrawberries.SecurityTestKit.*
import zstrawberries.cli.{Cli, SecurityCli}
import zstrawberries.model.*
import zstrawberries.model.Role.*
import zstrawberries.security.ApiKeys

object SecurityCliSpec extends ZIOSpecDefault:
  def cli(url: String, key: String, args: String*) =
    for
      before <- TestConsole.output.zip(TestConsole.outputErr)
      code   <- Cli.run(args.toList :+ "--url" :+ url, url, Some(key))
      out    <- TestConsole.output.map(_.drop(before._1.size).mkString)
      err    <- TestConsole.outputErr.map(_.drop(before._2.size).mkString)
    yield (code, out + err)

  def spec = suite("command line: access control")(
    test("key create, use within the role, rotate, revoke; whoami; audit, export, verify") {
      for
        a       <- app()
        port    <- Server.install(a.routes)
        url      = s"http://localhost:$port"
        made    <- cli(url, envKey, "key", "create", "ci", "--grants", "viewer")
        token    = made._2.linesIterator.flatMap(_.split("\\s+")).find(_.startsWith("zsk_")).get
        id       = ApiKeys.idOf(token).get
        who     <- cli(url, token, "whoami")
        read    <- cli(url, token, "jobs")
        denied  <- cli(url, token, "quiet")
        rotated <- cli(url, envKey, "key", "rotate", id)
        old     <- cli(url, token, "jobs")
        noYes   <- cli(url, envKey, "key", "revoke", id)
        revoked <- cli(url, envKey, "key", "revoke", id, "--yes")
        listed  <- cli(url, envKey, "keys")
        _       <- a.sec.audit.flush
        audit   <- cli(url, envKey, "audit", "--action", "keys.")
        verify  <- cli(url, envKey, "audit", "verify")
        file     = Files.createTempFile("zs-audit", ".jsonl")
        _       <- cli(url, envKey, "audit", "export", "--out", file.toString)
        offline <- cli(url, envKey, "audit", "verify", "--file", file.toString)
        badRole <- cli(url, envKey, "key", "create", "x", "--grants", "boss")
      yield assertTrue(made._1 == 0, who._2.contains("viewer"), read._1 == 0,
        denied._1 == 1, denied._2.contains("operator"), rotated._1 == 0, old._1 == 1,
        noYes._1 == 2, revoked._1 == 0, listed._2.contains("revoked"), !listed._2.contains(token),
        audit._2.contains("keys.create"), audit._2.contains("keys.rotate"),
        audit._2.contains("keys.revoke"), !audit._2.contains(token),
        verify._1 == 0, offline._1 == 0, badRole._1 == 2)
    },
    test("grants are read as ROLE[:PROJECT], separated by commas") {
      assertTrue(
        SecurityCli.parseGrants("viewer, operator:shop") ==
          Right(List(Grant(Viewer), Grant(Operator, Some("shop")))),
        SecurityCli.parseGrants("Admin") == Right(List(Grant(Admin))),
        SecurityCli.parseGrants("boss").isLeft, SecurityCli.parseGrants(" , ").isLeft)
    }
  ).provide(Server.defaultWith(_.onAnyOpenPort), Client.default, Scope.default) @@
    TestKit.aspects
