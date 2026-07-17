package fileserver

import zio.Clock.ClockLive
import zio.http.{Handler, Method, Middleware, Path, Response, Route, Routes, Server, url}
import zio.{Clock, Scope, ZIO, ZIOAppDefault, ZLayer}

object FileServer extends ZIOAppDefault {

  private def getFileExtension(fileName: String): String = {
    val lastDotIndex = fileName.lastIndexOf('.')
    if (lastDotIndex > 0 && lastDotIndex < fileName.length - 1) {
      fileName.substring(lastDotIndex + 1).toLowerCase
    } else {
      ""
    }
  }

  private val indexRedirect: Route[Any, Nothing] = Method.GET / "" -> Handler.succeed(Response.seeOther(url"index.html"))
  
  private val staticUIFiles: Routes[Any, Nothing] = Routes.empty @@ Middleware.serveResources(Path.empty, "ui")
  
  override def run: ZIO[Scope, Any, Unit] = for {
    _ <- ZIO.log("starting the file server")
    routes = staticUIFiles ++ Routes(indexRedirect, EndpointImplementations.downloadRoute)
    _ <- Server.serve(routes).provide(Server.default ++ ZLayer.succeed(ClockLive))
    _ <- ZIO.never
  } yield ()


}