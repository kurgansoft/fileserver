package fileserver

import com.linecorp.armeria.client.{ClientFactory, Endpoint, WebClient}
import com.linecorp.armeria.common.SessionProtocol.H1C
import sttp.capabilities.zio.ZioStreams
import sttp.client4.armeria.zio.ArmeriaZioBackend
import sttp.client4.{UriContext, asStreamAlwaysUnsafe, basicRequest}
import zio.{Ref, Scope, ZIO, ZIOAppDefault}

import scala.jdk.CollectionConverters.*
import java.nio.file.{Files, Path}
import zio.blocks.schema.json.*

// Set this program's working directory to match the FileServer's.
// The program will download all files directly in that directory.
// Subdirectories and their contents are not processed.
object ClientToExperiment extends ZIOAppDefault {

  // Modify this according to your experiment
  private val compressionLevel: Json.Number = Json.Number(9)

  private def getFileNamesFromCwd(): List[String] = {
    val cwd = Path.of("")
    val allEntries: List[Path] = Files.list(cwd).toList.asScala.toList
    val onlyTheFiles = allEntries.filter(path => Files.isRegularFile(path))
    onlyTheFiles.map(_.getFileName.toString)
  }

  private def createPayload(fileNames: List[String]): Json.Array =
    Json.Array(
      fileNames.map(fileName => Json.Array(
        Json.String(fileName), compressionLevel
      )) *
    )

  private val jsonPayloadForTheRequest: Json = createPayload(getFileNamesFromCwd())

  private val request =
    basicRequest
      .post(uri"download-zip")
      .contentType("application/json")
      .body(jsonPayloadForTheRequest.toString)
      .response(asStreamAlwaysUnsafe(ZioStreams))

  private val clientFactory: ClientFactory = ClientFactory.builder().build()

  private val webClient: WebClient =
    WebClient
      .builder(H1C, Endpoint.of("localhost", 8080))
      .responseTimeoutMillis(0) // No timeout for response
      .decorator((delegate, ctx, req) => {
        ctx.setMaxResponseLength(0) // Unlimited response size
        ctx.setResponseTimeoutMillis(600_000) // times out after 10 minutes
        delegate.execute(ctx, req)
      })
      .factory(clientFactory)
      .build()

  override def run: ZIO[Scope, Any, Unit] = for {
    _ <- ZIO.log("creating the backend for the client")
    backend <- ArmeriaZioBackend.usingClient(webClient)
    _ <- ZIO.log("sending the request")
    response <- backend.send(request)
    fileName = response.headers.find(_.name.equalsIgnoreCase("Content-Disposition")).map(_.value)
    _ <- ZIO.log(s"The filename should be (extracted from the 'Content-Disposition' response header): [$fileName]")
    mbCounter <- Ref.make[Int](0)
    _ <- response.body
      .rechunk(1024 * 1024)
      .mapChunksZIO(chunk => for {
          updatedMbCounter <- mbCounter.updateAndGet(_ + 1)
          _ <- ZIO.when(updatedMbCounter % 10 == 0)(ZIO.log(s"[$updatedMbCounter] MB was already downloaded."))
        } yield chunk
      )
      .runDrain
    approximateSize <- mbCounter.get
    _ <- ZIO.log(s"The approximate size of the zip file is [$approximateSize  MB].")
  } yield ()
}
