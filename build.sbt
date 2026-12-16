// z-strawberries build: `shared` (JVM + JS model), `server` (JVM engine + API), `dashboard` (JS UI).
ThisBuild / version      := "0.11.0"
ThisBuild / scalaVersion := "3.3.7"
ThisBuild / scalacOptions ++= Seq("-deprecation", "-feature")
ThisBuild / licenses     := List("Apache-2.0" -> url("https://www.apache.org/licenses/LICENSE-2.0"))
ThisBuild / homepage     := Some(url("https://github.com/paymaan73/z-strawberries"))

val zioVersion    = "2.1.23"
val schemaVersion = "1.7.5"
val ratisVersion  = "3.2.2"
val otelVersion   = "1.69.0"

// The model: case classes with JSON codecs and Schemas, compiled for JVM and for JS.
lazy val shared = crossProject(JVMPlatform, JSPlatform)
  .crossType(CrossType.Pure)
  .in(file("shared"))
  .settings(
    libraryDependencies ++= Seq(
      "dev.zio" %%% "zio-json"              % "0.7.44",
      "dev.zio" %%% "zio-schema"            % schemaVersion,
      "dev.zio" %%% "zio-schema-derivation" % schemaVersion
    )
  )

lazy val sharedJVM = shared.jvm
lazy val sharedJS  = shared.js

// The server: job engine, append-only log store, HTTP API.
lazy val server = project
  .in(file("server"))
  .enablePlugins(JavaAppPackaging)
  .dependsOn(sharedJVM)
  .settings(
    executableScriptName := "z-strawberries",
    Compile / mainClass  := Some("zstrawberries.Main"),
    libraryDependencies ++= Seq(
      "dev.zio"            %% "zio"                               % zioVersion,
      "dev.zio"            %% "zio-streams"                       % zioVersion,
      "dev.zio"            %% "zio-http"                          % "3.8.1",
      "dev.zio"            %% "zio-schema-json"                   % schemaVersion,
      "dev.zio"            %% "zio-logging"                       % "2.3.1",
      "dev.zio"            %% "zio-metrics-connectors-prometheus" % "2.3.1",
      // H2 only stands for "your app's database" in the ctx.sql demos.
      "com.h2database"      % "h2"                                % "2.3.232",
      "com.cronutils"       % "cron-utils"                        % "9.2.1",
      // Moving jobs in from Sidekiq and Bull/BullMQ: read their Redis keys.
      "redis.clients"       % "jedis"                             % "5.1.0",
      // Cluster mode: Raft (leader election + replicated log) from Apache Ratis.
      "org.apache.ratis"    % "ratis-server"                      % ratisVersion,
      "org.apache.ratis"    % "ratis-grpc"                        % ratisVersion,
      "org.apache.ratis"    % "ratis-metrics-default"             % ratisVersion,
      "dev.zio"            %% "zio-logging-slf4j2-bridge"         % "2.3.1", // library logs (Ratis and others)
      // The built-in assistant (docs/ai.md) calls the Claude API with the official SDK.
      "com.anthropic"       % "anthropic-java"                    % "3.19.0",
      // Tracing and metrics export over OTLP (docs/tracing.md); off unless turned on.
      "io.opentelemetry"    % "opentelemetry-api"                 % otelVersion,
      "io.opentelemetry"    % "opentelemetry-sdk"                 % otelVersion,
      "io.opentelemetry"    % "opentelemetry-exporter-otlp"       % otelVersion,
      "io.opentelemetry"    % "opentelemetry-sdk-extension-autoconfigure" % otelVersion,
      "io.opentelemetry"    % "opentelemetry-sdk-testing"         % otelVersion % Test,
      "dev.zio"            %% "zio-test"                          % zioVersion % Test,
      "dev.zio"            %% "zio-test-sbt"                      % zioVersion % Test
    ),
    run / fork          := true,
    run / connectInput  := false,
    run / javaOptions  ++= Seq("-Xmx512m"),
    run / baseDirectory := (ThisBuild / baseDirectory).value, // ./data is in the root
    Test / fork         := true,
    Test / parallelExecution := false
  )

// The dashboard: Laminar UI compiled to one JavaScript file that the server serves.
lazy val dashboard = project
  .in(file("dashboard"))
  .enablePlugins(ScalaJSPlugin)
  .dependsOn(sharedJS)
  .settings(
    scalaJSUseMainModuleInitializer := true,
    libraryDependencies ++= Seq(
      "com.raquo" %%% "laminar" % "17.2.0"
    )
  )

lazy val root = project
  .in(file("."))
  .aggregate(sharedJVM, sharedJS, server, dashboard)
  .settings(name := "z-strawberries", publish / skip := true)
