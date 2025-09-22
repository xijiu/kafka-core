package kafka.metrics;

import com.yammer.metrics.core.Gauge;
import com.yammer.metrics.core.Histogram;
import com.yammer.metrics.core.Meter;
import com.yammer.metrics.core.Metric;
import com.yammer.metrics.core.MetricName;
import com.yammer.metrics.core.Timer;
import kafka.metrics.converter.Converter;
import kafka.metrics.converter.LogEndOffsetConverter;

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

    /** 黑名单中的指标，这些指标统一不会被采集 */
    private static final Set<String> BLACK_METRIC_KEY_SET = Stream.of(
            "kafkaserver_clusterid", "sessionexpirelistener_sessionstate",
            "socketserver_controlplanenetworkprocessoravgidlepercent").collect(Collectors.toSet());

    /** 进行采集的指标集合 */
    private static final Set<String> COLLECT_METRIC_KEY_SET = Stream.of(
            "kafkacontroller_activecontrollercount",    // controller个数
            "kafkacontroller_globaltopiccount",     // 全量topic个数
            "replicamanager_partitioncount",    // 分区总数
            "replicamanager_leadercount",   // leader分区总数
            "brokertopicmetrics_bytesinpersec",   // 当前broker每秒写入流量
            "brokertopicmetrics_bytesoutpersec",  // 当前broker每秒消费流量
            "brokertopicmetrics_messagesinpersec",    // 当前broker每秒接收消息条数
            "requestmetrics_totaltimems",   // broker延迟相关信息
            "kafkarequesthandlerpool_requesthandleravgidlepercent",   // 网络线程使用率
            "kafkacontroller_offlinepartitionscount", // 离线分区数量
            "replicamanager_underreplicatedpartitions", // 未同步分区数量
            "log_logendoffset" // topic的LEO
    ).collect(Collectors.toSet());

    private static final List<Converter> CONVERTERS = Stream.of(new LogEndOffsetConverter()).collect(Collectors.toList());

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
            metricKey = formatToPrometheus(metricKey);
            if (!isValidMetricKey(metricKey)) {
                continue;
            }
            // 判断当前指标形态是否需要转换
            Converter converter = findConverter(metricKey);
            if (converter != null) {
                metricKey = converter.convertMetricKey();
                metricBeans = converter.convert(metricBeans, cluster, brokerId);
            }
            // metricBeans在经过convert后，是有可能变成empty的，因此需要加一下判断
            if (metricBeans == null || metricBeans.isEmpty()) {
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

    private Converter findConverter(String metricKey) {
        for (Converter converter : CONVERTERS) {
            if (converter.originMetricKey().equals(metricKey)) {
                return converter;
            }
        }
        return null;
    }

    private boolean isValidMetricKey(String metricKey) {
        if (metricKey != null && !metricKey.isEmpty()) {
            if (metricKey.matches("[a-z_]+")) {
                return COLLECT_METRIC_KEY_SET.contains(metricKey)
                        && !BLACK_METRIC_KEY_SET.contains(metricKey);
            } else {
                log.info("The metric key {} is invalid", metricKey);
            }
        }

        return false;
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
