// Organizations and projects: every project is its own engine with its own queues, jobs and
// log; projects survive a restart; the dispatcher finds a request's project.
package zstrawberries

import java.nio.file.{Files, Path}
import zio.*
import zio.http.*
import zio.test.*
import zstrawberries.TestKit.*
import zstrawberries.api.ProjectRoutes
import zstrawberries.engine.*
import zstrawberries.model.*
import zstrawberries.store.{LogStoreConfig, InMemoryStore}

object ProjectsSpec extends ZIOSpecDefault:
  val noop = JobHandler("noop", _ => ZIO.unit)

  val tools: ZIO[Scope, Throwable, Tools] =
    for
      calls <- Ref.make(Vector.empty[String])
      name  <- Random.nextUUID
      db    <- AppDb.make(s"test-$name")
    yield Tools(FakeHttp(calls), db, "http://fake")

  def tempDir: ZIO[Scope, Throwable, Path] =
    ZIO.acquireRelease(ZIO.attemptBlocking(Files.createTempDirectory("zs-projects")))(dir =>
      ZIO.attemptBlocking {
        val walk = Files.walk(dir)
        try walk.sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.delete(p)) finally walk.close()
      }.ignore)

  /** Projects on a data dir, with a built-in engine of one queue "main". */
  def projects(dir: Path): ZIO[Scope, Throwable, Projects[Unit]] =
    for
      t       <- tools
      builtIn <- TestKit.engine(Setup(List(queue("main")), List(noop), Nil))
      ps      <- Projects.make("acme", "Acme Inc", LogStoreConfig.default(dir.toString), List(noop), builtIn, (_, _) => ())
                   .provideSome[Scope](ZLayer.succeed(t))
    yield ps

  def engineOf(ps: Projects[Unit], name: String): Task[Engine] =
    ps.running(name).someOrFail(RuntimeException(s"no $name")).map(_.engine)

  // Each test closes its own scope (its engines and logs) while the live clock is still on.
  def scopedTest[E](name: String)(body: => ZIO[Scope, E, TestResult]) = test(name)(ZIO.scoped(body))

  def spec = suite("the organization and its projects")(
    scopedTest("POST /projects takes the short queue form: a name and what differs") {
      for
        dir    <- tempDir
        ps     <- projects(dir)
        routes  = ProjectRoutes.manage(ps)
        body    = """{"name":"tmp","title":"Temp","queues":[{"name":"q1","partitions":2},{"name":"q2"}]}"""
        res    <- routes.runZIO(Request.post("/projects", Body.fromString(body))
                    .addHeader(Header.ContentType(MediaType.application.json)))
        info   <- ps.project("tmp").mapError(e => RuntimeException(e.message))
        q1      = info.queues.find(_.name == "q1").get
        q2      = info.queues.find(_.name == "q2").get
        noName <- routes.runZIO(Request.post("/projects", Body.fromString("""{"name":"tmp2","queues":[{"partitions":1}]}"""))
                    .addHeader(Header.ContentType(MediaType.application.json)))
        why    <- noName.body.asString
      yield assertTrue(
        res.status == Status.Ok,
        q1.partitions == 2, q1.strategy == FullStrategy.BackPressure, q1.capacity.isEmpty,
        q1.maxAttempts == 3, q1.backoffMillis == 1000L, q1.timeoutSeconds == 300L,
        q2.partitions == 1,
        noName.status == Status.BadRequest, why.contains("queues[0].name is missing")
      )
    },
    scopedTest("a project has its own queues and jobs") {
      for
        dir   <- tempDir
        ps    <- projects(dir)
        info  <- ps.add(NewProject("shop", None, List(queue("emails", 2))))
        shop  <- engineOf(ps, "shop")
        main  <- engineOf(ps, "default")
        job   <- enqueue(shop, request("emails", "noop"))
        _     <- waitForStatus(shop, job.id, JobStatus.Succeeded)
        other <- main.store.get(job.id)
        wrong <- shop.jobs.enqueue(request("main", "noop")).either
        org   <- ps.org
      yield assertTrue(
        info.name == "shop", info.title == "shop",
        other.isEmpty, wrong.isLeft,
        org.name == "acme", org.title == "Acme Inc",
        org.projects.map(_.name) == List("default", "shop"),
        org.projects(1).jobs == 1,
        org.projects.head.builtIn
      )
    },
    scopedTest("names, queues and the built-in project are checked") {
      for
        dir   <- tempDir
        ps    <- projects(dir)
        bad   <- ps.add(NewProject("Web Shop")).either
        _     <- ps.add(NewProject("shop"))
        twice <- ps.add(NewProject("shop")).either
        dflt  <- ps.add(NewProject("default")).either
        q0    <- ps.add(NewProject("x", None, List(queue("a", 0)))).either
        dup   <- ps.add(NewProject("y", None, List(queue("a"), queue("a")))).either
        chDf  <- ps.change("default", ProjectChange(Some("t"))).either
        rmDf  <- ps.remove("default").either
        none  <- ps.remove("nope").either
      yield assertTrue(
        bad.isLeft, twice.isLeft, dflt.isLeft, q0.isLeft, dup.isLeft, chDf.isLeft, rmDf.isLeft, none.isLeft,
        Projects.checkOrg("acme").isRight, Projects.checkOrg("Acme Inc").isLeft
      )
    },
    scopedTest("projects and their jobs survive a restart") {
      for
        dir <- tempDir
        id  <- ZIO.scoped {
                 for
                   ps   <- projects(dir)
                   _    <- ps.add(NewProject("shop", Some("Web shop"), List(queue("emails"))))
                   shop <- engineOf(ps, "shop")
                   job  <- enqueue(shop, request("emails", "noop"))
                   _    <- waitForStatus(shop, job.id, JobStatus.Succeeded)
                 yield job.id
               }
        ps   <- projects(dir)
        shop <- engineOf(ps, "shop")
        job  <- shop.store.get(id)
        p    <- ps.project("shop")
      yield assertTrue(job.map(_.status).contains(JobStatus.Succeeded), p.title == "Web shop", p.jobs == 1)
    },
    scopedTest("queues change, but not while a removed queue has unfinished jobs") {
      for
        dir   <- tempDir
        ps    <- projects(dir)
        _     <- ps.add(NewProject("shop", None, List(queue("emails"), queue("later"))))
        shop  <- engineOf(ps, "shop")
        _     <- shop.jobs.enqueue(request("later", "noop").copy(delaySeconds = Some(3600)))
        stuck <- ps.change("shop", ProjectChange(None, Some(List(queue("emails"))))).either
        moved <- ps.change("shop", ProjectChange(Some("Shop"), Some(List(queue("later"), queue("reports", 3)))))
        fresh <- engineOf(ps, "shop")
        job   <- enqueue(fresh, request("reports", "noop"))
        _     <- waitForStatus(fresh, job.id, JobStatus.Succeeded)
        kept  <- fresh.store.list(Some("later"), Some(JobStatus.Scheduled), 10)
      yield assertTrue(
        stuck.isLeft, moved.title == "Shop",
        moved.queues.map(_.name) == List("later", "reports"),
        kept.size == 1
      )
    },
    scopedTest("removing a project deletes its log") {
      for
        dir   <- tempDir
        ps    <- projects(dir)
        _     <- ps.add(NewProject("shop", None, List(queue("emails"))))
        _     <- ps.remove("shop")
        gone  <- ps.running("shop")
        files <- ZIO.attemptBlocking(Files.exists(dir.resolve("projects/shop")))
        org   <- ps.org
      yield assertTrue(gone.isEmpty, !files, org.projects.map(_.name) == List("default"))
    },
    test("the dispatcher finds a request's project") {
      val prefix = Request.get(URL.decode("/projects/shop/jobs/42").toOption.get)
      val header = Request.get(URL.decode("/jobs").toOption.get).addHeader("X-Project", "shop")
      val cookie = Request.get(URL.decode("/queues").toOption.get).addHeader("Cookie", "a=b; zs_project=mobile")
      val plain  = Request.get(URL.decode("/jobs").toOption.get)
      val bad    = Request.get(URL.decode("/jobs").toOption.get).addHeader("X-Project", "acme/shop")
      val (name, inner) = ProjectRoutes.target(prefix).toOption.get
      val path   = inner.path.encode
      val names  = List(header, cookie, plain).map(r => ProjectRoutes.target(r).toOption.map(_._1))
      val wrong  = ProjectRoutes.target(bad).isLeft
      assertTrue(
        name == "shop", path == "/jobs/42",
        names == List(Some("shop"), Some("mobile"), Some("default")),
        wrong
      )
    },
    test("the project list replays the same on every node") {
      import zstrawberries.cluster.RegistryMachine.*
      val p1 = Projects.SavedProject("shop", "Shop", 1, List(queue("a")))
      val p2 = Projects.SavedProject("mobile", "Mobile", 2, Nil)
      val changes = List(Change.Put(p1), Change.Put(p2), Change.Put(p1.copy(title = "Web shop")), Change.Remove("mobile"))
      val end = changes.foldLeft(Projects.Saved(Nil))(applyTo)
      assertTrue(end.projects == List(p1.copy(title = "Web shop")))
    }
  ) @@ TestKit.aspects @@ TestAspect.sequential
