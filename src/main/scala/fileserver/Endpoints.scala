package fileserver

import zio.http.{MediaType, RoutePattern, Status}
import zio.http.codec.HttpCodec
import zio.http.endpoint.{AuthType, Endpoint}
import zio.stream.ZStream

object Endpoints {
  val downloadZipEndpoint: Endpoint[Unit, List[(String, Int)], String, (ZStream[Any, Nothing, Byte], String), AuthType.None] =
    Endpoint(RoutePattern.POST / "download-zip")
      .in[List[(String, Int)]]
      .outStream[Byte](MediaType.application.`octet-stream`)
      .outHeader(HttpCodec.headerAs[String]("Content-Disposition"))
      .outError[String](Status.BadRequest)
}
