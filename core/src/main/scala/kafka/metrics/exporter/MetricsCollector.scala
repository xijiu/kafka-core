package kafka.metrics.exporter

import kafka.coordinator.group.GroupMetadataManager
import kafka.metrics.{AbstractCollector, MetricsBasicCollector, MetricsJMXCollector}
import kafka.server.{ReplicaManager, ZkMetadataCache}
import org.apache.kafka.common.network.ListenerName

class MetricsCollector(private val brokerId: Int,
                       private val replicaManager: ReplicaManager,
                       private val groupManager: GroupMetadataManager,
                       private val metadataCache: ZkMetadataCache,
                       private val listenerName: ListenerName) {

  AbstractCollector.init(brokerId)

  private val collectorArr: Array[AbstractCollector] = Array(
    new MetricsJMXCollector,
    new MetricsBasicCollector,
    new DiskUsageCollector(replicaManager),
    new GroupCommitedOffsetCollector(groupManager)
  )

  def collect(): String = {
    AbstractCollector.reset(metadataCache.getClusterMetadata("metrics", listenerName))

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
}    