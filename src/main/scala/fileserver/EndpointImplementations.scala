package fileserver

import zio.compress.ArchiveEntry
import zio.compress.custom.CustomZipArchiver
import zio.http.Route
import zio.stream.ZStream
import zio.{Clock, NonEmptyChunk, ZIO}

import java.nio.file.Path

object EndpointImplementations {
  
  private val dtf = java.time.format.DateTimeFormatter.ofPattern("yyyyMMdd_HHmmss") 
  
  private def createStreamFromRelativePath(segments: NonEmptyChunk[String]): ZStream[Any, Throwable, Byte] = {
    val filePath = Path.of(segments.head, segments.tail*)
    ZStream.fromPath(filePath)
  }

  val downloadRoute: Route[Clock, Nothing] = Endpoints.downloadZipEndpoint.implement(filePaths => {
    val archiveEntriesWithStreamsAndCompressionLevels: List[(ArchiveEntry[?, ?], ZStream[Any, Throwable, Byte], Int)] = filePaths.map(
      { case (fileName, compressionLevel) =>
        val segments = fileName.split("/")
        val parts = NonEmptyChunk.fromIterable(segments.head, segments.tail)
        (ArchiveEntry(parts.last), createStreamFromRelativePath(parts), compressionLevel)
      }
    )

    val entriesForArchiver: List[(ArchiveEntry[Option, Any], Int, ZStream[Any, Throwable, Byte])] =
      archiveEntriesWithStreamsAndCompressionLevels.map { case (entry, stream, compressionLevel) =>
        (entry.asInstanceOf[ArchiveEntry[Option, Any]], compressionLevel, stream)
      }

    val zipStream = ZStream.fromIterable(entriesForArchiver).via(CustomZipArchiver.archive).orDie

    for {
      clock <- ZIO.service[Clock]
      filename <- clock.currentDateTime.map(_.format(dtf))
      _ <- ZIO.log(s"Starting to stream the following files: [${filePaths.map(_._1).mkString(", ")}]")
    } yield (zipStream, s"$filename.zip")


  })

}
