ThisBuild / scalaVersion := "2.13.18"
ThisBuild / version := "0.1.0"

val sparkVersion = "4.2.1"

lazy val root = (project in file("."))
  .settings(
    name := "spark-scala",
    libraryDependencies ++= Seq(
      // Provided: the apache/spark image already has Spark, so the fat jar leaves it out.
      "org.apache.spark" %% "spark-sql" % sparkVersion % Provided,
      // Not in the image, so it goes into the fat jar.
      "org.apache.spark" %% "spark-sql-kafka-0-10" % sparkVersion,
      "org.scalatest" %% "scalatest" % "3.2.20" % Test
    ),
    assembly / assemblyJarName := "streaming.jar"
  )