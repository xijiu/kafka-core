package kafka.metrics.exporter

import kafka.metrics.{AbstractCollector, MetricsBasicCollector, MetricsJMXCollector}
import kafka.server.ReplicaManager

object MetricsCollector {

  private var init = false

  private val collectorArr: Array[AbstractCollector] = Array(
//    new MetricsJMXCollector,
    new MetricsBasicCollector,
    DiskUsageCollector
  )

  def collect(): String = {
    if (!init) throw new IllegalStateException("Metrics collector not initialized")
    AbstractCollector.reset()

    val result = new StringBuilder
    collectorArr.foreach(collector => {
      try {
        result.append(collector.collect())
      } catch {
        case e: Exception => e.printStackTrace()
      }
    })

    result.toString
  }

  def init(brokerId: Int, replicaManager: ReplicaManager): Unit = {
    if (!init) {
      AbstractCollector.init(brokerId)
      DiskUsageCollector.replicaManager = replicaManager
      init = true
    }
  }
}    