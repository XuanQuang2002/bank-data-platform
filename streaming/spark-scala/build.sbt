ThisBuild / scalaVersion := "2.13.18"
ThisBuild / version := "0.1.0"

val sparkVersion = "4.2.1"
val deltaVersion = "4.4.1"

lazy val root = (project in file("."))
  .settings(
    name := "spark-scala",
    libraryDependencies ++= Seq(
      // Provided: the apache/spark image already has Spark, so the fat jar leaves it out.
      "org.apache.spark" %% "spark-sql" % sparkVersion % Provided,
      // Provided: the Delta jars are baked into our Spark image (Dockerfile.spark).
      "io.delta" %% "delta-spark_4.2" % deltaVersion % Provided,
      // Not in the image, so it goes into the fat jar. Hadoop comes with the image, so leave it out.
      ("org.apache.spark" %% "spark-sql-kafka-0-10" % sparkVersion)
        .exclude("org.apache.hadoop", "hadoop-client-runtime")
        .exclude("org.apache.hadoop", "hadoop-client-api"),
      // Not in the image, so it goes into the fat jar. intransitive(): its dependencies
      // (xz, scala-parallel-collections, spark-tags) are already in the image and clash in assembly.
      ("org.apache.spark" %% "spark-avro" % sparkVersion).intransitive(),
      "org.scalatest" %% "scalatest" % "3.2.20" % Test
    ),
    assembly / assemblyJarName := "streaming.jar",
    // The image already has the Scala library.
    assemblyPackageScala / assembleArtifact := false,
    // Spark needs these JVM flags on Java 17+. The list is copied from Spark 4.2.1's own test setup.
    // fork := true runs tests in a separate JVM so the flags take effect.
    Test / fork := true,
    Test / javaOptions ++= Seq(
      "--add-opens=java.base/java.lang=ALL-UNNAMED",
      "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
      "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
      "--add-opens=java.base/java.io=ALL-UNNAMED",
      "--add-opens=java.base/java.net=ALL-UNNAMED",
      "--add-opens=java.base/java.nio=ALL-UNNAMED",
      "--add-opens=java.base/java.util=ALL-UNNAMED",
      "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
      "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED",
      "--add-opens=java.base/jdk.internal.ref=ALL-UNNAMED",
      "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
      "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
      "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
      "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED",
      "-Dio.netty.tryReflectionSetAccessible=true"
    )
  )