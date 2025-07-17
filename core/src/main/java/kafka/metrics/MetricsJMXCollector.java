package kafka.metrics;

import com.yammer.metrics.core.Gauge;
import com.yammer.metrics.core.Histogram;
import com.yammer.metrics.core.Meter;
import com.yammer.metrics.core.Metric;
import com.yammer.metrics.core.MetricName;
import com.yammer.metrics.core.Timer;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * 用来收集指标的服务
 */
public class MetricsJMXCollector extends AbstractCollector {

    private static final Set<String> BLACK_METRIC_KEY_SET = Stream.of(
            "kafkaserver_clusterid", "sessionexpirelistener_sessionstate",
            "socketserver_controlplanenetworkprocessoravgidlepercent").collect(Collectors.toSet());

    @Override
    public String doCollect() {
        StringBuilder builder = new StringBuilder();
        // 收集kafka标准的JMX指标
        collectJMXMetrics(builder);
        return builder.toString();
    }

    /**
     * 收集Kafka暴露的JMX指标
     */
    private void collectJMXMetrics(StringBuilder builder) {
        Map<MetricName, Metric> metricMap = KafkaYammerMetrics.defaultRegistry().allMetrics();
        Map<String, List<MetricBean>> metricTypeMap = classifyMetricData(metricMap);

        for (Map.Entry<String, List<MetricBean>> entry : metricTypeMap.entrySet()) {
            String metricKey = entry.getKey();
            List<MetricBean> metricBeans = entry.getValue();
            if (metricBeans == null || metricBeans.isEmpty()) {
                continue;
            }
            metricKey = adjustMetricKey(metricKey);
            if (!isValidMetricKey(metricKey)) {
                continue;
            }

            MetricBean metricBean = metricBeans.get(0);
            if (metricBean.metric instanceof Meter) {
                appendForMeter(builder, metricKey, metricBeans);
            } else if (metricBean.metric instanceof Gauge) {
                appendForGauge(builder, metricKey, metricBeans);
            } else if (metricBean.metric instanceof Histogram) {
                appendForHistogram(builder, metricKey, metricBeans);
            } else if (metricBean.metric instanceof Timer) {
                appendForTimer(builder, metricKey, metricBeans);
            }
        }
    }

    private boolean isValidMetricKey(String metricKey) {
        if (metricKey != null && !metricKey.isEmpty()) {
            if (metricKey.matches("[a-z_]+")) {
                return !BLACK_METRIC_KEY_SET.contains(metricKey);
            } else {
                log.info("The metric key {} is invalid", metricKey);
            }
        }

        return false;
    }

    private String adjustMetricKey(String metricKey) {
        return metricKey
                .replaceAll("-", "_")
                .toLowerCase();
    }

    private void appendForTimer(StringBuilder builder, String metricKey, List<MetricBean> metricBeans) {
        appendSum(builder, metricKey, metricBeans, metric -> String.valueOf(((Timer) metric).sum()));
        appendCount(builder, metricKey, metricBeans, metric -> String.valueOf(((Timer) metric).count()));
        appendOneMinuteRate(builder, metricKey, metricBeans, metric -> String.valueOf(((Timer) metric).oneMinuteRate()));
    }

    private void appendForHistogram(StringBuilder builder, String metricKey, List<MetricBean> metricBeans) {
        // 首先统计直方图的sum变量，作为一个metric独立上报
        appendSum(builder, metricKey, metricBeans, metric -> String.valueOf(((Histogram) metric).sum()));
        // 其次统计直方图的count变量
        appendCount(builder, metricKey, metricBeans, metric -> String.valueOf(((Histogram) metric).count()));
    }

    private void appendForGauge(StringBuilder builder, String metricKey, List<MetricBean> metricBeans) {
        appendBatchMetrics(builder, metricKey, metricBeans, metric -> String.valueOf(((Gauge<?>) metric).value()));
    }

    private void appendForMeter(StringBuilder builder, String metricKey, List<MetricBean> metricBeans) {
        appendOneMinuteRate(builder, metricKey, metricBeans, metric -> String.valueOf(((Meter) metric).oneMinuteRate()));
    }




    private void appendOneMinuteRate(StringBuilder builder, String metricKey, List<MetricBean> metricBeans, Transfer transfer) {
        metricKey += "_oneminuterate";
        appendBatchMetrics(builder, metricKey, metricBeans, transfer);
    }

    private void appendSum(StringBuilder builder, String metricKey, List<MetricBean> metricBeans, Transfer transfer) {
        metricKey += "_sum";
        appendBatchMetrics(builder, metricKey, metricBeans, transfer);
    }

    private void appendCount(StringBuilder builder, String metricKey, List<MetricBean> metricBeans, Transfer transfer) {
        metricKey += "_count";
        appendBatchMetrics(builder, metricKey, metricBeans, transfer);
    }

    /**
     * 数据进行分类，方便后续的 prometheus 输出
     */
    private static Map<String, List<MetricBean>> classifyMetricData(Map<MetricName, Metric> metricMap) {
        Map<String, List<MetricBean>> metricTypeMap = new HashMap<>();
        for (Map.Entry<MetricName, Metric> entry : metricMap.entrySet()) {
            MetricName metricName = entry.getKey();
            Metric metric = entry.getValue();
            // 数据做好分类
            String key = metricName.getType() + "_" + metricName.getName();
            metricTypeMap.computeIfAbsent(key, k -> new ArrayList<>()).add(new MetricBean(metricName, metric));
        }
        return metricTypeMap;
    }
}
