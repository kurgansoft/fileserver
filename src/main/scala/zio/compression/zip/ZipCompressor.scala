package zio.compression.zip

import zio.compression.gzip_payload_extraction.{GzipExtractionInfo, GzipPayloadExtractor}
import zio.stream.ZStream
import zio.{Ref, ZIO}

object ZipCompressor {

  private case class Entry(fileName: String, offset: Int = 0, gzipExtractionInfo: GzipExtractionInfo = GzipExtractionInfo())

  private case class BookKeeper(entries: List[Entry], sizeOfTheLastEntry: Int = -1) {
    def updateEntryAtIndex(index: Int, updaterFunction: Entry => Entry): BookKeeper = {
      val theUpdatedEntry = updaterFunction(entries(index))
      this.copy(entries = entries.updated(index, theUpdatedEntry))
    }
  }

  private def createDataDescriptor(gzipExtractionInfoRef: Ref[GzipExtractionInfo]): ZIO[Any, Nothing, DataDescriptor] =
    for {
      gzipExtractionInfo <- gzipExtractionInfoRef.get
      dataDescriptor = DataDescriptor(gzipExtractionInfo.crc, gzipExtractionInfo.compressedSize, gzipExtractionInfo.originalSize)
    } yield dataDescriptor


   private def createDataDescriptorStream(gzipExtractionInfoRef: Ref[GzipExtractionInfo], dataDescriptorLength: Ref[Int]): ZStream[Any, Throwable, Byte] =
     ZStream.scoped(
       for {
         gzipExtractionInfo <- gzipExtractionInfoRef.get
         dataDescriptorByteArray <- createDataDescriptor(gzipExtractionInfoRef).map(_.asByteArray)
         _ <- dataDescriptorLength.set(dataDescriptorByteArray.length)
       } yield ZStream.fromIterable(dataDescriptorByteArray)
     ).flatten

   private def createEmptyStream(bookKeeperRef: Ref[BookKeeper],
                                 gzipExtractionInfoRef: Ref[GzipExtractionInfo],
                                 index: Int,
                                 localFileHeaderLength: Int,
                                 dataDescriptorLengthRef: Ref[Int],
                                 lastOne: Boolean
                                ): ZStream[Any, Throwable, Byte] =
     ZStream.scoped(
       for {
         gzipExtractionInfo <- gzipExtractionInfoRef.get
         _ <- bookKeeperRef.update(current =>
           current.updateEntryAtIndex(index, _.copy(gzipExtractionInfo = gzipExtractionInfo))
         )
         dataDescriptorLength <- dataDescriptorLengthRef.get
         _ <- ZIO.when(!lastOne)(
           bookKeeperRef.update(current => {
             val nextOffset = current.entries(index).offset +
               localFileHeaderLength +
               gzipExtractionInfo.compressedSize +
               dataDescriptorLength
             current.updateEntryAtIndex(index + 1, _.copy(offset = nextOffset))
           })
         )
         _ <- ZIO.when(lastOne)(
           bookKeeperRef.update(_.copy(sizeOfTheLastEntry = localFileHeaderLength +
             gzipExtractionInfo.compressedSize +
             dataDescriptorLength)
           )
         )
       } yield ZStream.empty
     ).flatten

  private def createStreamFromOneFile(
    fileName: String,
    index: Int,
    gzipStream: ZStream[Any, Throwable, Byte],
    bookKeepingRef: Ref[BookKeeper],
    lastOne: Boolean = false
  ): ZStream[Any, Throwable, Byte] = ZStream.scoped(
    for {
      dataDescriptorLengthRef <- Ref.make[Int](-1)
      localFileHeaderAsByteArray = LocalFileHeader(fileName).asByteArray
      gzipExtractionInfoRef <- Ref.make(GzipExtractionInfo())
      gzipPayloadStream = gzipStream.via(GzipPayloadExtractor.createGunzipPipeLine(ref = gzipExtractionInfoRef))
      dataDescriptor <- createDataDescriptor(gzipExtractionInfoRef)
     } yield ZStream.fromIterable(localFileHeaderAsByteArray) ++
       gzipPayloadStream ++
       createDataDescriptorStream(gzipExtractionInfoRef, dataDescriptorLengthRef) ++
       createEmptyStream(bookKeepingRef, gzipExtractionInfoRef, index, localFileHeaderAsByteArray.length, dataDescriptorLengthRef, lastOne)
   ).flatten

  private def createTocStream(bookKeeperRef: Ref[BookKeeper]): ZStream[Any, Throwable, Byte] = ZStream.scoped(
    for {
      bookKeeper <- bookKeeperRef.get
      centralDirectoryHeaders = bookKeeper.entries.map(entry =>
        CentralDirectoryHeader(
          entry.fileName,
          entry.gzipExtractionInfo.crc,
          entry.gzipExtractionInfo.compressedSize,
          entry.gzipExtractionInfo.originalSize,
          entry.offset)
      )
      centralDirectoryHeadersBytes = centralDirectoryHeaders.flatMap(_.asByteArray)
      endOfCentralDirectory =
        EndOfCentralDirectory(
          bookKeeper.entries.size,
          centralDirectoryHeadersBytes.size,
          bookKeeper.entries.last.offset + bookKeeper.sizeOfTheLastEntry
        )
    } yield ZStream.fromIterable(centralDirectoryHeadersBytes ++ endOfCentralDirectory.asByteArray)
  ).flatten

  private def firstPart(list: List[(String, ZStream[Any, Throwable, Byte])], bookKeeperRef: Ref[BookKeeper]): ZStream[Any, Throwable, Byte] = {
    assert(list.nonEmpty)

    val withoutLast = list.take(list.size - 1)

    def createStreamWithIndex(index: Int) = {
      val fileName = list(index)._1
      val gzipStream = list(index)._2
      val lastOne = index == list.size - 1
      createStreamFromOneFile(fileName, index, gzipStream, bookKeeperRef, lastOne)
    }

    list.indices
      .map(index => createStreamWithIndex(index))
      .reduce(_ ++ _)
  }

  def create(list: List[(String, ZStream[Any, Throwable, Byte])]): ZStream[Any, Throwable, Byte] = ZStream.scoped(
    for {
      bookKeepingRef: Ref[BookKeeper] <- Ref.make(
        BookKeeper(list.map(
        { case (fileName, _) => Entry(fileName = fileName)}
      )))
    } yield firstPart(list, bookKeepingRef) ++ createTocStream(bookKeepingRef)
  ).flatten
}
