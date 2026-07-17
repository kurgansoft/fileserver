package zio.compress.custom

import zio.compress.Zip.zipArchiveEntryToUnderlying
import zio.compress.{ArchiveEntry, Defaults}
import zio.stream.{Take, ZPipeline, ZStream}
import zio.{Chunk, Queue, Runtime, Trace, Unsafe, ZIO}

import java.io.{BufferedOutputStream, OutputStream}
import java.util.zip.{ZipEntry, ZipOutputStream}

// As of version 2.1.3 of the 'zio-streams-compress-zip' library,
// there is no support to create a zip file, where the entries have different compression levels.
// That is the reason that the below hack was created.
object CustomZipArchiver {

  // copied from zio.compress.JavaIoInterop object
  private final class QueueOutputStream[E](runtime: Runtime[Any], queue: Queue[Take[E, Byte]])
    extends OutputStream {
    override def write(b: Int): Unit =
      offer(Take.single(b.toByte))

    override def write(b: Array[Byte]): Unit =
      offer(Take.chunk(Chunk.fromArray(java.util.Arrays.copyOf(b, b.length))))

    override def write(b: Array[Byte], off: Int, len: Int): Unit =
      offer(Take.chunk(Chunk.fromArray(java.util.Arrays.copyOfRange(b, off, off + len))))

    override def close(): Unit =
      offer(Take.end)

    private def offer(take: Take[Nothing, Byte]): Unit = {
      val _ = Unsafe.unsafe { implicit unsafe =>
        runtime.unsafe.run {
          queue.offer(take)
        }
      }
    }
  }

  // copied from zio.compress.JavaIoInterop object
  private def viaOutputStream[In, OS <: OutputStream](
                                                       makeOutputStream: OutputStream => OS,
                                                       chunkSize: Int = Defaults.DefaultChunkSize,
                                                       queueSize: Int = Defaults.DefaultChunkedQueueSize,
                                                     )(
                                                       streamWriter: (ZStream[Any, Throwable, In], OS) => ZIO[Any, Throwable, Unit]
                                                     ): ZPipeline[Any, Throwable, In, Byte] =
    ZPipeline.fromFunction[Any, Throwable, In, Byte] { stream =>
      ZStream.unwrapScoped {
        for {
          runtime <- ZIO.runtime[Any]
          queue <- ZIO.acquireRelease(Queue.bounded[Take[Throwable, Byte]](queueSize))(_.shutdown)
          // Note that we need to close the result from `makeOutputStream`. Therefore, `makeOutputStream` can not be
          // executed as a part of `streamWriter`.
          _ <- ZIO
            .attemptBlocking {
              val queueOutputStream = new BufferedOutputStream(new QueueOutputStream(runtime, queue), chunkSize)
              makeOutputStream(queueOutputStream)
            }
            .flatMap { outputStream =>
              streamWriter(stream, outputStream)
                .onDoneCause(
                  cause => ZIO.unless(cause.isInterruptedOnly)(queue.offer(Take.failCause(cause))),
                  _ => ZIO.attemptBlockingInterrupt(outputStream.close()).orDie,
                )
            }
            .forkScoped
        } yield ZStream.fromQueue(queue).flattenTake
      }
    }

  def archive(implicit
   trace: Trace
  ): ZPipeline[Any, Throwable, (ArchiveEntry[Option, Any], Int, ZStream[Any, Throwable, Byte]), Byte] =
    viaOutputStream { outputStream =>
      new ZipOutputStream(outputStream)
    } { case (entryStream, zipOutputStream: ZipOutputStream) =>
      entryStream
        .mapZIO { case (archiveEntry, deflateCompressionLevel, contentStream) =>
          def entry = archiveEntry.underlying[ZipEntry]
          zipOutputStream.setLevel(deflateCompressionLevel)
          ZIO.attemptBlockingInterrupt(zipOutputStream.putNextEntry(entry)) *>
            contentStream.runForeachChunk { chunk =>
              ZIO.attemptBlockingInterrupt(zipOutputStream.write(chunk.toArray))
            } *>
            ZIO.attemptBlockingInterrupt(zipOutputStream.closeEntry())
        }
        .runDrain
    }
}
