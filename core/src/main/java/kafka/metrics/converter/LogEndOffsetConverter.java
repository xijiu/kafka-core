package kafka.metrics.converter;

import com.yammer.metrics.core.Gauge;
import com.yammer.metrics.core.Metric;
import com.yammer.metrics.core.MetricName;
import kafka.metrics.AbstractCollector;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.utils.LogContext;
import org.slf4j.Logger;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class LogEndOffsetConverter implements Converter {

    private static final Logger log = new LogContext().logger(LogEndOffsetConverter.class);

    @Override
    public String originMetricKey() {
        return "log_logendoffset";
    }

    @Override
    public String convertMetricKey() {
        return AbstractCollector.selfDefPrefix + "log_topic_logendoffset";
    }

    @Override
    public List<AbstractCollector.MetricBean> convert(List<AbstractCollector.MetricBean> beanList,
                                                      Cluster cluster, int currentBrokerId) {
        if (beanList == null || beanList.isEmpty()) {
            return beanList;
        }
        try {
            // 将数据转换为结构化的列表
            List<LogEndOffsetBean> logEndOffsetList = toLogEndOffsetBean(beanList);
            // 只保留leader的partition数据
            logEndOffsetList = filterLeaderTopicPartition(logEndOffsetList, cluster, currentBrokerId);
            // 按照topic粒度收集LEO信息
            Map<String, Long> topicAndLeoMap = collectToTopicAndLeo(logEndOffsetList);
            // 转换为MetricBean的形式
            return convertToTopicLevel(topicAndLeoMap);
        } catch (Exception e) {
            log.error("Failed to convert log end offset", e);
            return beanList;
        }
    }

    private List<LogEndOffsetBean> filterLeaderTopicPartition(List<LogEndOffsetBean> logEndOffsetList,
                                                              Cluster cluster, int currentBrokerId) {
        return logEndOffsetList.stream()
                .filter(b -> cluster.partition(new TopicPartition(b.topic, b.partition)).leader().id() == currentBrokerId)
                .collect(Collectors.toList());
    }

    private List<AbstractCollector.MetricBean> convertToTopicLevel(Map<String, Long> topicAndLeoMap) {
        List<AbstractCollector.MetricBean> resultList = new ArrayList<>();
        for (Map.Entry<String, Long> entry : topicAndLeoMap.entrySet()) {
            String topic = entry.getKey();
            Long leo = entry.getValue();
            // scope的格式以.隔开，如： partition.8.topic.batch_create_topic_test_2
            // 另外，由于scope的内容不允许出现“.” ，因此需要将其替换为_
            String scope = "topic." + topic.replaceAll("\\.", "_");
            String mbeanName = "topic=" + topic;
            MetricName metricName = new MetricName("group", "type", "name", scope, mbeanName);
            Gauge<Long> metric = new Gauge<Long>() {
                @Override
                public Long value() {
                    return leo;
                }
            };
            resultList.add(new AbstractCollector.MetricBean(metricName, metric));
        }
        return resultList;
    }

    private Map<String, Long> collectToTopicAndLeo(List<LogEndOffsetBean> logEndOffsetList) {
        Map<String, Long> topicAndLeoMap = new HashMap<>();
        for (LogEndOffsetBean logEndOffsetBean : logEndOffsetList) {
            if (topicAndLeoMap.containsKey(logEndOffsetBean.topic)) {
                long sum = topicAndLeoMap.get(logEndOffsetBean.topic) + logEndOffsetBean.leo;
                topicAndLeoMap.replace(logEndOffsetBean.topic, sum);
            } else {
                topicAndLeoMap.put(logEndOffsetBean.topic, logEndOffsetBean.leo);
            }
        }
        return topicAndLeoMap;
    }

    private List<LogEndOffsetBean> toLogEndOffsetBean(List<AbstractCollector.MetricBean> beanList) {
        List<LogEndOffsetBean> logEndOffsetList = new ArrayList<>();
        for (AbstractCollector.MetricBean metricBean : beanList) {
            MetricName metricName = metricBean.getMetricName();
            Metric metric = metricBean.getMetric();
            long leo = Long.parseLong(((Gauge<?>) metric).value().toString());

            String topic = "";
            int partition = -1;
            String mBeanName = metricName.getMBeanName();
            String[] split = mBeanName.split(",");
            for (String pair : split) {
                String[] elementArr = pair.split("=");
                if (elementArr.length == 2) {
                    if ("topic".equals(elementArr[0])) {
                        topic = elementArr[1];
                    } else if ("partition".equals(elementArr[0])) {
                        partition = Integer.parseInt(elementArr[1]);
                    }
                }
            }
            if (!topic.isEmpty() && partition != -1) {
                logEndOffsetList.add(new LogEndOffsetBean(topic, partition, leo));
            }
        }
        return logEndOffsetList;
    }

    private static class LogEndOffsetBean {
        private final String topic;
        private final int partition;
        private final long leo;
        private LogEndOffsetBean(String topic, int partition, long leo) {
            this.topic = topic;
            this.partition = partition;
            this.leo = leo;
        }
    }
}
