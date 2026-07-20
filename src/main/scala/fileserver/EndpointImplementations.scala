package fileserver

import zio.compress.ArchiveEntry
import zio.compress.custom.CustomZipArchiver
import zio.http.Route
import zio.stream.ZStream
import zio.{Clock, IO, NonEmptyChunk, ZIO}

import java.nio.file.{Files, Path}

object EndpointImplementations {
  
  private val dtf = java.time.format.DateTimeFormatter.ofPattern("yyyyMMdd_HHmmss") 
  
  private def createStreamFromRelativePath(segments: NonEmptyChunk[String]): ZStream[Any, Throwable, Byte] = {
    val filePath = Path.of(segments.head, segments.tail*)
    ZStream.fromPath(filePath)
  }

  private def fileNamesWithInvalidCompressionLevels(filePaths: List[(String, Int)]): List[(String, Int)] =
    filePaths.filter({ case (fileName, compressionLevel) => compressionLevel < 0 || compressionLevel > 9})

  private def invalidFileNames(filePaths: List[(String, Int)]): List[(String, Int)] = {
    val cwd = Path.of("")
    val allEntries: List[Path] = filePaths.map(_._1).map(cwd.resolve)
    val invalidFileIndexes = allEntries.zipWithIndex.filter({
      case (path, index) => !Files.isRegularFile(path)
    }).map(_._2)

    invalidFileIndexes.map(filePaths(_))
  }

  private def validatePayload(payload: List[(String, Int)]): IO[String, Unit] = {
    val invalidCompressionLevelMessage: Option[String] =
      fileNamesWithInvalidCompressionLevels(payload).map(_._1) match {
        case List() => None
        case nonEmpty => Some(s"The following entries have invalid compression levels:\n\t${nonEmpty.mkString("\n\t")}")
      }
    for {
      invalidFileNames <- ZIO.attemptBlocking(invalidFileNames(payload)).orDie
      invalidFileNamesMessage = invalidFileNames.map(_._1) match {
        case List() => None
        case nonEmpty => Some(s"The following entries are unavailabe/invalid:\n\t${nonEmpty.mkString("\n\t")}")
      }
      _ <- ZIO.when(invalidCompressionLevelMessage.nonEmpty || invalidFileNamesMessage.nonEmpty)(
        ZIO.fail(s"The payload contains the following problems:\n\n${(invalidCompressionLevelMessage.toList ++ invalidFileNamesMessage.toList).mkString("\n")}")
      )
    } yield ()
  }

  val downloadRoute: Route[Clock, Nothing] = Endpoints.downloadZipEndpoint.implement(filePaths => {
    lazy val archiveEntriesWithStreamsAndCompressionLevels: List[(ArchiveEntry[Option, Any], ZStream[Any, Throwable, Byte], Int)] = filePaths.map(
      { case (fileName, compressionLevel) =>
        val segments = fileName.split("/")
        val parts = NonEmptyChunk.fromIterable(segments.head, segments.tail)
        (ArchiveEntry(parts.last), createStreamFromRelativePath(parts), compressionLevel)
      }
    )

    lazy val entriesForArchiver: List[(ArchiveEntry[Option, Any], Int, ZStream[Any, Throwable, Byte])] =
      archiveEntriesWithStreamsAndCompressionLevels.map { case (entry, stream, compressionLevel) =>
        (entry, compressionLevel, stream)
      }

    lazy val zipStream = ZStream.fromIterable(entriesForArchiver).via(CustomZipArchiver.archive)
      .tapError(e => ZIO.logError("e => " + e))
      .orDie

    for {
      clock <- ZIO.service[Clock]
      _ <- validatePayload(filePaths)
      filename <- clock.currentDateTime.map(_.format(dtf))
      _ <- ZIO.log(s"Starting to stream the following files: [${filePaths.map(_._1).mkString(", ")}]")
    } yield (zipStream, s"$filename.zip")

  })

}
