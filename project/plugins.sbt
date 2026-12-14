// Scala.js compiles Scala to JavaScript; crossproject lets `shared` build for JVM and JS.
addSbtPlugin("org.scala-js"       % "sbt-scalajs"              % "1.22.0")
addSbtPlugin("org.portable-scala" % "sbt-scalajs-crossproject" % "1.3.2")
// `sbt server/stage` builds a start script + jars (used by the Dockerfile).
addSbtPlugin("com.github.sbt"     % "sbt-native-packager"      % "1.11.1")
