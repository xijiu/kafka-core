package kafka.metrics.exporter

import com.yammer.metrics.core.{Gauge, Metric, MetricName}
import kafka.coordinator.group.GroupMetadataManager
import kafka.metrics.AbstractCollector
import kafka.metrics.AbstractCollector.appendBatchSelfDefMetric
import kafka.utils.Logging

import java.util

/**
 * Group已提交位点的的收集器
 */
class GroupCommitedOffsetCollector(private val groupManager: GroupMetadataManager) extends AbstractCollector with Logging {

  @Override
  def doCollect(): String = {
    // 如果当前broker没有group信息，那么快速返回
    if (groupManager.currentGroups.size <= 0) {
      return ""
    }

    val builder = new java.lang.StringBuilder()
    appendBatchSelfDefMetric(builder, "group_commited_offset", buildGroupOffsetMetricBeans(), (metric: Metric) => String.valueOf(metric.asInstanceOf[Gauge[_]].value))

    builder.toString
  }

  private def buildGroupOffsetMetricBeans(): util.List[AbstractCollector.MetricBean] = {
    val metricBeans: util.List[AbstractCollector.MetricBean] = new util.ArrayList[AbstractCollector.MetricBean]()

    groupManager.currentGroups.foreach(group => {
      val groupOffsetMap = groupManager.getOffsets(group.groupId, requireStable = false, None)
      groupOffsetMap.foreach { case (topicPartition, partitionData) =>
        val topic = topicPartition.topic()
        val partition = topicPartition.partition()
        val leo = partitionData.offset

        // scope的格式以.隔开，如： partition.8.topic.batch_create_topic_test_2
        val scope = "group." + group.groupId + ".topic." + topic + ".partition." + partition
        val mbeanName = "group=" + group.groupId + ",topic=" + topic + ",partition=" + partition
        val metricName = new MetricName("group", "type", "name", scope, mbeanName)
        val metric = new Gauge[Long]() {
          override def value: Long = leo
        }
        val metricBean = new AbstractCollector.MetricBean(metricName, metric)
        metricBeans.add(metricBean)
      }
    })

    metricBeans
  }
}