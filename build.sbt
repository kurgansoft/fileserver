ThisBuild / scalaVersion := "3.8.4"

val sttpVersion = "4.0.26"
val zioStreamsCompressVersion = "2.1.3"
val zioBlocksVersion = "0.0.47"

lazy val root = (project in file("."))
  .settings(
    name := "fileserver",
    libraryDependencies ++= Seq(
      "dev.zio" %% "zio" % "2.1.26",
      "dev.zio" %% "zio-http" % "3.11.3",
      "dev.zio" %% "zio-streams-compress-zip" % zioStreamsCompressVersion,
      "dev.zio" %% "zio-streams-compress-gzip" % zioStreamsCompressVersion,
      "com.softwaremill.sttp.client4" %% "zio" % sttpVersion,
      "com.softwaremill.sttp.client4" %% "armeria-backend-zio" % sttpVersion,
      "dev.zio" %% "zio-blocks-schema" % zioBlocksVersion
    )
  )
