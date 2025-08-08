package kafka.metrics.exporter

import kafka.metrics.AbstractCollector
import kafka.metrics.AbstractCollector.appendSingleSelfDefMetric
import kafka.server.ReplicaManager
import kafka.utils.Logging

class DiskUsageCollector(private val replicaManager: ReplicaManager) extends AbstractCollector with Logging {

  @Override
  def doCollect(): String = {
    val builder = new java.lang.StringBuilder()
    // 磁盘使用量
    appendSingleSelfDefMetric(builder, "disk_used_size", diskUsedSize())
    // 磁盘总大小
    appendSingleSelfDefMetric(builder, "disk_total_size", diskTotalSize())

    builder.toString
  }

  /**
   * 当前磁盘总大小
   */
  private def diskTotalSize(): String = {

    val diskSizeGBStr = System.getenv("KAFKA_CFG_LOG_RETENTION_DISK_USAGE")
    if (diskSizeGBStr != null && diskSizeGBStr.nonEmpty) {
      val diskSizeGB = try {
        Integer.parseInt(diskSizeGBStr)
      } catch {
        case e: Exception => error(s"convert KAFKA_CFG_LOG_RETENTION_DISK_USAGE to int failed, diskSizeGBStr $diskSizeGBStr", e)
          0
      }

      return String.valueOf(diskSizeGB * 1024L * 1024L * 1024L)
    }

    String.valueOf(0)
  }

  /**
   * 获取已经使用磁盘的大小
   */
  private def diskUsedSize(): String = {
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

    String.valueOf(sum)
  }
}