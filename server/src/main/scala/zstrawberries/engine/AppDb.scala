// "Your app's database" for the ctx.sql demos: an in-memory H2 database.
// This is NOT where z-strawberries keeps its own state (that is the log in the data dir).
package zstrawberries.engine

import java.sql.DriverManager
import zio.*

trait AppDb:
  /** Runs INSERT/UPDATE/DELETE with `?` parameters; returns the changed row count. */
  def execute(sql: String, args: Any*): Task[Int]

  /** Runs a SELECT and returns the first column of every row as text. */
  def strings(sql: String, args: Any*): Task[List[String]]

/** The real database, over JDBC. */
final class JdbcAppDb(url: String) extends AppDb:
  def execute(sql: String, args: Any*): Task[Int] =
    ZIO.attemptBlocking {
      val connection = DriverManager.getConnection(url)
      try
        val statement = connection.prepareStatement(sql)
        args.zipWithIndex.foreach((arg, i) => statement.setObject(i + 1, arg))
        statement.executeUpdate()
      finally connection.close()
    }

  def strings(sql: String, args: Any*): Task[List[String]] =
    ZIO.attemptBlocking {
      val connection = DriverManager.getConnection(url)
      try
        val statement = connection.prepareStatement(sql)
        args.zipWithIndex.foreach((arg, i) => statement.setObject(i + 1, arg))
        val rows = statement.executeQuery()
        val out  = List.newBuilder[String]
        while rows.next() do out += rows.getString(1)
        out.result()
      finally connection.close()
    }

object AppDb:
  /** A fresh in-memory database with the demo tables. `name` keeps test DBs apart. */
  def make(name: String = "app"): Task[AppDb] =
    val db = JdbcAppDb(s"jdbc:h2:mem:$name;DB_CLOSE_DELAY=-1")
    for
      _ <- db.execute("CREATE TABLE IF NOT EXISTS demo_users (name VARCHAR PRIMARY KEY)")
      _ <- db.execute("CREATE TABLE IF NOT EXISTS report_parts (part VARCHAR PRIMARY KEY)")
      _ <- db.execute("CREATE TABLE IF NOT EXISTS demo_customers (name VARCHAR PRIMARY KEY)")
    yield db

  val layer: ZLayer[Any, Throwable, AppDb] = ZLayer.fromZIO(make())
