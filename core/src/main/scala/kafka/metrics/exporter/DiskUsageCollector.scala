package kafka.metrics.exporter

import kafka.metrics.AbstractCollector
import kafka.metrics.AbstractCollector.appendSingleMetric
import kafka.server.ReplicaManager

object DiskUsageCollector extends AbstractCollector {

  var replicaManager: ReplicaManager = _

  @Override
  def doCollect(): String = {
    val partitions = replicaManager.logManager.allLogs.map(_.topicPartition).toSet

    val partitionsLogDirs = replicaManager.describeLogDirs(partitions)

    var sum = 0L
    partitionsLogDirs.foreach { result =>
      val topics = result.topics()

      topics.forEach { topic =>
        val partitions = topic.partitions()

        partitions.forEach { partition =>
          sum += partition.partitionSize()
        }
      }
    }

    val builder = new java.lang.StringBuilder()
    appendSingleMetric(builder, "disk_used_size", String.valueOf(sum))

    builder.toString
  }
}