// The audit log: every change is recorded with who, role, what, target, project, result,
// address, time and request id; reads only when asked; the hash chain verifies and shows a
// changed or removed record; retention keeps the chain checkable; export and filters work;
// the state survives a restart and a compaction.
package zstrawberries

import java.nio.file.Files
import zio.*
import zio.http.*
import zio.json.*
import zio.test.*
import zstrawberries.SecurityTestKit.*
import zstrawberries.model.*
import zstrawberries.model.Role.*
import zstrawberries.security.*

object AuditSpec extends ZIOSpecDefault:
  def record(n: Int, at: Long = java.lang.System.currentTimeMillis): AuditRecord =
    AuditRecord(0, at, s"actor$n", "key", "admin", "jobs.retry", "POST", s"/jobs/$n/retry", s"$n",
      "default", "ok", 200, "127.0.0.1", s"req-$n", "single")

  def spec = suite("audit log")(
    test("a change is recorded with who, role, what, target, project, result and request id") {
      for
        a     <- app()
        op    <- key(a.sec, "deployer", Grant(Operator, Some("shop")))
        job   <- body(a.routes, post("/projects/shop/jobs", op, enqueueBody())
                   .addHeader("X-Request-Id", "rid-1")).flatMap(r => as[Job](r._2))
        _     <- a.sec.audit.flush
        page  <- a.sec.audit.query(AuditFilter())
        r      = page.records.head
        id     = ApiKeys.idOf(op).get
      yield assertTrue(page.records.size == 1, r.actor == id, r.actorKind == "key",
        r.role == "operator",
        r.action == "jobs.enqueue", r.project == "shop", r.result == "ok", r.status == 200,
        r.requestId == "rid-1", r.method == "POST", r.path == "/projects/shop/jobs",
        r.node == "single",
        r.hash.length == 64, r.seq == 1L)
    },
    test("a replay needs operator, its result viewer; the replay and its allow-live are audited") {
      for
        a      <- app()
        op     <- key(a.sec, "op", Grant(Operator))
        viewer <- key(a.sec, "viewer", Grant(Viewer))
        job    <- body(a.routes, post("/jobs", op, enqueueBody())).flatMap(r => as[Job](r._2))
        _      <- TestKit.waitForStatus(a.engines("default"), job.id, JobStatus.Succeeded)
        denied <- code(a.routes, post(s"/jobs/${job.id}/replays", viewer))
        made   <- body(a.routes, post(s"/jobs/${job.id}/replays", op,
                    RehearsalRequest(allowLive = true).toJson)).flatMap(r => as[Rehearsal](r._2))
        seen   <- code(a.routes, get(s"/jobs/${job.id}/replays/${made.id}", viewer))
        list   <- code(a.routes, get(s"/jobs/${job.id}/replays", viewer))
        calls  <- code(a.routes, get(s"/jobs/${job.id}/calls", viewer))
        _      <- a.sec.audit.flush
        page   <- a.sec.audit.query(AuditFilter(action = Some("jobs.replay")))
        byRes   = page.records.map(r => r.result -> r.target).toMap
      yield assertTrue(denied == 403, made.status == RehearsalStatus.Succeeded, seen == 200,
        list == 200, calls == 200, made.by == "op", page.records.size == 2,
        byRes("ok") == s"${job.id}/replays/${made.id} allow-live", byRes.contains("denied"))
    },
    test("denied and unauthenticated changes are recorded too; reads are not by default") {
      for
        a      <- app()
        viewer <- key(a.sec, "viewer", Grant(Viewer))
        _      <- code(a.routes, post("/jobs", viewer, enqueueBody()))
        _      <- code(a.routes, Request.post("/quiet", Body.empty))
        _      <- code(a.routes, get("/jobs", viewer))
        _      <- a.sec.audit.flush
        page   <- a.sec.audit.query(AuditFilter())
        byAction = page.records.map(r => r.action -> (r.result, r.status, r.actor)).toMap
      yield assertTrue(page.records.size == 2,
        byAction("jobs.enqueue") == ("denied", 403, ApiKeys.idOf(viewer).get),
        byAction("quiet.on") == ("denied", 401, "unknown"))
    },
    test("with the setting on, reads are recorded as well") {
      for
        a      <- app()
        _      <- code(a.routes,
                    put("/auth/settings", envKey, SecuritySettings(auditReads = true).toJson))
        _      <- code(a.routes, get("/queues", envKey))
        _      <- a.sec.audit.flush
        page   <- a.sec.audit.query(AuditFilter(action = Some("queues.list")))
        all    <- a.sec.audit.query(AuditFilter())
      yield assertTrue(page.records.size == 1, all.records.exists(_.action == "settings.update"))
    },
    test("creating a key names the key in the record and never its token") {
      for
        a     <- app()
        made  <- body(a.routes,
                   post("/auth/keys", envKey, NewApiKey("ci", List(Grant(Viewer))).toJson))
        key   <- as[CreatedApiKey](made._2)
        _     <- a.sec.audit.flush
        page  <- a.sec.audit.query(AuditFilter(action = Some("keys.")))
      yield assertTrue(page.records.map(_.target) == List(key.key.id),
        !page.records.toJson.contains(key.token))
    },
    test("the hash chain verifies; filters find records by actor, action prefix and result") {
      for
        a     <- app()
        op    <- key(a.sec, "op", Grant(Operator))
        _     <- ZIO.foreachDiscard(1 to 3)(_ => code(a.routes, post("/jobs", op, enqueueBody())))
        _     <- code(a.routes, post("/auth/keys", op, NewApiKey("x", List(Grant(Viewer))).toJson))
        _     <- a.sec.audit.flush
        check <- body(a.routes, get("/audit/verify", envKey))
                   .flatMap(r => as[AuditVerification](r._2))
        jobs  <- body(a.routes, get("/audit?action=jobs.", envKey))
                   .flatMap(r => as[AuditPage](r._2))
        deny  <- body(a.routes, get("/audit?result=denied", envKey))
                   .flatMap(r => as[AuditPage](r._2))
        mine  <- a.sec.audit.query(AuditFilter(actor = Some(ApiKeys.idOf(op).get), limit = 2))
      yield assertTrue(check.ok, check.checked == 4L, jobs.total == 3,
        deny.records.map(_.action) == List("keys.create"),
        mine.records.size == 2, mine.total == 4, mine.records.head.seq > mine.records(1).seq)
    },
    test("a record changed or removed on disk breaks the chain, and is reported") {
      for
        dir   <- tempDir
        store <- FileSecurityStore.make(dir.toString)
        _     <- store.audit(Chunk.fromIterable((1 to 5).map(record(_))))
        file   = dir.resolve("security").resolve("changes.log")
        lines  = Files.readAllLines(file).toArray.toList.map(_.toString)
        write  = (ls: List[String]) =>
                   ZIO.attempt(Files.write(file, ls.mkString("", "\n", "\n").getBytes))
        _     <- write(lines.updated(2, lines(2).replace("actor3", "mallory")))
        edited <- FileSecurityStore.make(dir.toString).flatMap(_.state)
        _     <- write(lines.patch(1, Nil, 1))
        gap   <- FileSecurityStore.make(dir.toString).flatMap(_.state)
        _     <- write(lines)
        clean <- FileSecurityStore.make(dir.toString).flatMap(_.state)
      yield assertTrue(edited.problem.exists(_.contains("record 3")),
        gap.problem.exists(_.contains("record 3")), clean.problem.isEmpty, clean.verify.ok,
        clean.audit.size == 5)
    },
    test("the chain check finds changes, removals and reordering in a list of records") {
      val chain =
        (1 to 4).foldLeft(SecurityState.empty)((s, n) => SecurityState.append(s, record(n)))
      val rs    = chain.audit
      val changed = rs.updated(1, rs(1).copy(target = "other"))
      val removed = rs.patch(2, Nil, 1)
      val swapped = rs.updated(1, rs(2)).updated(2, rs(1))
      assertTrue(chain.verify.ok, chain.verify.head == rs.last.hash,
        !AuditChain.verify(changed, AuditChain.genesis).ok,
        !AuditChain.verify(removed, AuditChain.genesis).ok,
        !AuditChain.verify(swapped, AuditChain.genesis).ok)
    },
    test("retention drops the oldest records and keeps the rest verifiable from the anchor") {
      val day   = 86400000L
      val now   = java.lang.System.currentTimeMillis
      val base  = SecurityState.applyChange(SecurityState.empty,
        SecurityChange.SettingsPut(SecuritySettings(auditRetentionDays = 7, auditMaxRecords = 100)))
      val old   = (1 to 10).map(n => record(n, now - 30 * day))
      val many  = (11 to 160).map(n => record(n, now))
      val s     = (old ++ many).foldLeft(base)(SecurityState.append)
      assertTrue(s.audit.size == 100, s.audit.head.seq == 61L, s.anchor == s.audit.head.prevHash,
        s.verify.ok, s.nextSeq == 161L)
    },
    test("the export is JSON lines that verify on their own; an edited export does not") {
      for
        a     <- app()
        _     <- ZIO.foreachDiscard(1 to 3)(_ =>
                   code(a.routes, post("/jobs", envKey, enqueueBody())))
        _     <- a.sec.audit.flush
        out   <- a.routes.runZIO(get("/audit/export", envKey))
        text  <- out.body.asString
        lines  = text.linesIterator.toList
        good   = AuditChain.verifyExport(lines.iterator)
        edited = lines.updated(1, lines(1).replace("jobs.enqueue", "jobs.delete"))
        bad    = AuditChain.verifyExport(edited.iterator)
      yield assertTrue(out.rawHeader("Content-Type").exists(_.contains("ndjson")), lines.size == 3,
        good.ok, good.checked == 3L, !bad.ok)
    },
    test("keys, users, settings and the audit log survive a restart and a compaction") {
      for
        dir    <- tempDir
        store  <- FileSecurityStore.make(dir.toString, compactAfter = 4)
        (k, t)  = ApiKeys.create(NewApiKey("ci", List(Grant(Viewer))), "test", 1L)
        _      <- store.change(SecurityChange.KeyPut(k))
        _      <- store.change(
                    SecurityChange.UserPut(UserInfo("ana@example.com", List(Grant(Admin)))))
        _      <- store.change(SecurityChange.SettingsPut(SecuritySettings(auditReads = true)))
        _      <- store.audit(Chunk.fromIterable((1 to 6).map(record(_))))
        _      <- store.audit(Chunk(record(7)))
        before <- store.state
        again  <- FileSecurityStore.make(dir.toString).flatMap(_.state)
        snap    = Files.exists(dir.resolve("security").resolve("state.json"))
      yield assertTrue(snap, again == before, again.verify.ok, again.audit.size == 7,
        ApiKeys.check(again, t, 2L).isDefined, again.settings.auditReads)
    },
    test("with encryption at rest the security files are encrypted, and read back") {
      import EncryptionSpec.{on1, only2}
      for
        dir    <- tempDir
        store  <- FileSecurityStore.make(dir.toString, compactAfter = 3, cipher = on1)
        (k, t)  = ApiKeys.create(NewApiKey("ci-secret-name", List(Grant(Viewer))), "test", 1L)
        _      <- store.change(SecurityChange.KeyPut(k))
        _      <- store.audit(Chunk.fromIterable((1 to 4).map(record(_))))
        before <- store.state
        sec     = dir.resolve("security")
        texts   = List("state.json", "changes.log").map(f => Files.readString(sec.resolve(f)))
        again  <- FileSecurityStore.make(dir.toString, cipher = on1).flatMap(_.state)
        noKey  <- FileSecurityStore.make(dir.toString, cipher = only2).either
        plain  <- FileSecurityStore.make(dir.toString).either
        key    <- Sessions.secret(None, dir.toString, on1)
        keyTxt  = Files.readString(sec.resolve("session.key"))
        key2   <- Sessions.secret(None, dir.toString, on1)
      yield assertTrue(
        texts.forall(_.linesIterator.filter(_.nonEmpty).forall(_.startsWith("enc1:k1:"))),
        texts.exists(_.nonEmpty), !texts.exists(_.contains("ci-secret-name")),
        !texts.exists(_.contains("actor1")), again == before,
        ApiKeys.check(again, t, 2L).isDefined,
        noKey.left.exists(_.getMessage.contains("'k1'")), plain.isLeft,
        keyTxt.startsWith("enc1:k1:"), key.sameElements(key2), key.length > 32)
    },
    test("in a cluster's meta snapshot the access control part is encrypted when on") {
      import EncryptionSpec.on1
      val (k, _) = ApiKeys.create(NewApiKey("ci-secret-name", List(Grant(Viewer))), "test", 1L)
      val state  = SecurityState.applyChange(SecurityState.empty, SecurityChange.KeyPut(k))
      val saved  = zstrawberries.engine.Projects.Saved(Nil, clusterVersion = 7)
      val C      = zstrawberries.cluster.ClusterSecurity
      val sealedText = C.snapshot(saved, state, Some(on1.seal))
      val plainText  = C.snapshot(saved, state)
      val warned     = scala.collection.mutable.ListBuffer.empty[String]
      assertTrue(!sealedText.contains("ci-secret-name"), sealedText.contains("enc1:k1:"),
        sealedText.fromJson[zstrawberries.engine.Projects.Saved].exists(_.clusterVersion == 7),
        C.fromSnapshot(sealedText, on1).keys == state.keys,
        C.fromSnapshot(plainText, on1).keys == state.keys,
        C.fromSnapshot(sealedText, warn = warned += _) == SecurityState.empty,
        warned.exists(_.contains("'k1'")))
    },
    test("a cut last line (a crash while writing) is ignored") {
      for
        dir   <- tempDir
        store <- FileSecurityStore.make(dir.toString)
        _     <- store.audit(Chunk(record(1), record(2)))
        file   = dir.resolve("security").resolve("changes.log")
        _     <- ZIO.attempt(Files.writeString(file, "{\"Audited\":{\"rec",
                   java.nio.file.StandardOpenOption.APPEND))
        s     <- FileSecurityStore.make(dir.toString).flatMap(_.state)
      yield assertTrue(s.problem.isEmpty, s.audit.size == 2)
    }
  ).provideSome[Scope](Client.default) @@ TestKit.aspects
