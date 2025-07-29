package kafka.metrics.exporter

import com.sun.net.httpserver.{HttpExchange, HttpHandler, HttpServer}
import kafka.metrics.AbstractCollector
import kafka.server.ReplicaManager
import kafka.utils.Logging

import java.io.IOException
import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets
import java.util.concurrent.atomic.AtomicBoolean

object MetricWebServer extends Logging {

  private val started = new AtomicBoolean(false)
  private var PORT = -1

  def start(brokerId: Int, replicaManager: ReplicaManager, port: Int): Unit = {
    if (started.get()) return

    PORT = port

    this.synchronized {
      if (started.get()) return

      MetricsCollector.init(brokerId, replicaManager)

      val server = try {
        HttpServer.create(new InetSocketAddress(PORT), 5)
      } catch {
        case e: IOException => throw new RuntimeException(e)
      }

      server.createContext("/metrics", new MetricsHandler)
      server.start()
      info(s"metric collect web server started on port $PORT, broker id $brokerId")
      started.set(true)
    }
  }

  private class MetricsHandler extends HttpHandler {
    override def handle(exchange: HttpExchange): Unit = {
      val begin = System.currentTimeMillis()
      val resp = doCollect(begin)

      exchange.getResponseHeaders().add("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
      exchange.sendResponseHeaders(200, resp.length)
      exchange.getResponseBody().write(resp)
      exchange.close()

      val totalCost = System.currentTimeMillis() - begin
      info(s"collect finished, metrics counter ${AbstractCollector.collectCounter()}, size ${resp.length} byte, total time cost $totalCost ms")
    }

    private def doCollect(begin: Long): Array[Byte] = {
      val metricsContent = try {
        MetricsCollector.collect()
      } catch {
        case e: Exception =>
          error("collect metrics error", e)
          null
      }

      val result = if (metricsContent != null && metricsContent.nonEmpty) {
        metricsContent.getBytes(StandardCharsets.UTF_8)
      } else {
        Array.empty[Byte]
      }

      info(s"pure collect time cost ${System.currentTimeMillis() - begin} ms")
      result
    }
  }
}    