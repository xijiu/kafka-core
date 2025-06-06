package kafka.metrics;

import com.yammer.metrics.core.Gauge;
import com.yammer.metrics.core.Histogram;
import com.yammer.metrics.core.Meter;
import com.yammer.metrics.core.Metric;
import com.yammer.metrics.core.MetricName;
import com.yammer.metrics.core.Timer;
import org.apache.kafka.common.utils.LogContext;
import org.slf4j.Logger;

import javax.management.Attribute;
import javax.management.AttributeList;
import javax.management.MBeanServer;
import javax.management.ObjectName;
import javax.management.openmbean.CompositeData;
import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 用来收集指标的服务
 */
public class MetricsCollector {

    private static int brokerId = -1;

    private static volatile String brokerLabel = null;

    private static final String[] cpuCollectAttrs = {"ProcessCpuLoad", "AvailableProcessors"};

    private static final ThreadLocal<Integer> collectMetricsCount = ThreadLocal.withInitial(() -> 0);

    private static volatile Logger log = null;

    public static String collect() {
        initLog();
        resetCounter();

        StringBuilder builder = new StringBuilder();
        collectJMXMetrics(builder);
        collectBasicMetrics(builder);

        return builder.toString();
    }

    private static void initLog() {
        if (log == null) {
            synchronized (MetricsCollector.class) {
                if (log == null) {
                    LogContext logContext = new LogContext("[metrics collect] ");
                    log = logContext.logger(MetricsCollector.class);
                }
            }
        }
        log.info("prepare to collect metrics");
    }

    /**
     * 收集基础指标，即cpu、memory
     */
    private static void collectBasicMetrics(StringBuilder builder) {
        try {
            appendCpu(builder);
            appendMemory(builder);
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    private static void appendMemory(StringBuilder builder) throws Exception {
        ObjectName objectName = new ObjectName("java.lang:type=Memory");
        MBeanServer mbs = ManagementFactory.getPlatformMBeanServer();
        CompositeData compositeData = (javax.management.openmbean.CompositeData) mbs.getAttribute(objectName, "HeapMemoryUsage");
        Object used = compositeData.get("used");
        Object committed = compositeData.get("committed");
        String memoryRate = String.format("%.5f", ((Long) used).doubleValue() / ((Long) committed).doubleValue());

        String metricKey = "memory_used_size";
        appendType(builder, metricKey);
        appendSingleCommon(builder, metricKey, null, String.valueOf(used));

        metricKey = "memory_max_size";
        appendType(builder, metricKey);
        appendSingleCommon(builder, metricKey, null, String.valueOf(committed));

        metricKey = "heap_memory_usage";
        appendType(builder, metricKey);
        appendSingleCommon(builder, metricKey, null, memoryRate);
    }

    private static void appendCpu(StringBuilder builder) throws Exception {
        MBeanServer mbs = ManagementFactory.getPlatformMBeanServer();
        ObjectName mbeanName = new ObjectName("java.lang:type=OperatingSystem");
        AttributeList attributeList = mbs.getAttributes(mbeanName, cpuCollectAttrs);
        List<Attribute> attributes = attributeList.asList();
        Object cpu = attributes.get(0).getValue();
        Object availableProcessors = attributes.get(1).getValue();
        String cpuRate = formatDouble((double) cpu * (int) availableProcessors * 100);
        String metricKey = "cpu_usage_size";
        appendType(builder, metricKey);
        appendSingleCommon(builder, metricKey, null, cpuRate);
    }


    private static String formatDouble(double val) {
        return String.format("%.2f", val);
    }

    /**
     * 收集Kafka暴露的JMX指标
     */
    private static void collectJMXMetrics(StringBuilder builder) {
        Map<MetricName, Metric> metricMap = KafkaYammerMetrics.defaultRegistry().allMetrics();
        Map<String, List<MetricBean>> metricTypeMap = classifyMetricData(metricMap);

        for (Map.Entry<String, List<MetricBean>> entry : metricTypeMap.entrySet()) {
            String metricKey = entry.getKey();
            List<MetricBean> metricBeans = entry.getValue();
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

    private static void appendForTimer(StringBuilder builder, String metricKey, List<MetricBean> metricBeans) {
        appendSum(builder, metricKey, metricBeans, metric -> String.valueOf(((Timer) metric).sum()));
        appendCount(builder, metricKey, metricBeans, metric -> String.valueOf(((Timer) metric).count()));
        appendOneMinuteRate(builder, metricKey, metricBeans, metric -> String.valueOf(((Timer) metric).oneMinuteRate()));
    }

    private static void appendForHistogram(StringBuilder builder, String metricKey, List<MetricBean> metricBeans) {
        // 首先统计直方图的sum变量，作为一个metric独立上报
        appendSum(builder, metricKey, metricBeans, metric -> String.valueOf(((Histogram) metric).sum()));
        // 其次统计直方图的count变量
        appendCount(builder, metricKey, metricBeans, metric -> String.valueOf(((Histogram) metric).count()));
    }

    private static void appendForGauge(StringBuilder builder, String metricKey, List<MetricBean> metricBeans) {
        appendCommon(builder, metricKey, metricBeans, metric -> String.valueOf(((Gauge<?>) metric).value()));
    }

    private static void appendForMeter(StringBuilder builder, String metricKey, List<MetricBean> metricBeans) {
        appendOneMinuteRate(builder, metricKey, metricBeans, metric -> String.valueOf(((Meter) metric).oneMinuteRate()));
    }




    private static void appendOneMinuteRate(StringBuilder builder, String metricKey, List<MetricBean> metricBeans, Transfer transfer) {
        metricKey += "_oneminuterate";
        appendCommon(builder, metricKey, metricBeans, transfer);
    }

    private static void appendSum(StringBuilder builder, String metricKey, List<MetricBean> metricBeans, Transfer transfer) {
        metricKey += "_sum";
        appendCommon(builder, metricKey, metricBeans, transfer);
    }

    private static void appendCount(StringBuilder builder, String metricKey, List<MetricBean> metricBeans, Transfer transfer) {
        metricKey += "_count";
        appendCommon(builder, metricKey, metricBeans, transfer);
    }

    private static void appendCommon(StringBuilder builder, String metricKey, List<MetricBean> metricBeans, Transfer transfer) {
        // 首先拼接定义，例如：# TYPE requestmetrics_localtimems_sum untyped
        appendType(builder, metricKey);
        // 接下来拼接每个指标项的具体内容
        appendBatchCommon(builder, metricKey, metricBeans, transfer);
    }

    private static void appendType(StringBuilder builder, String metricKey) {
        builder.append("# TYPE ").append(metricKey.toLowerCase()).append(" untyped\n");
    }

    private static void appendBatchCommon(StringBuilder builder, String metricKey, List<MetricBean> metricBeans, Transfer transfer) {
        for (MetricBean metricBean : metricBeans) {
            appendSingleCommon(builder, metricKey, metricBean.metricName, transfer.transfer(metricBean.metric));
        }
    }

    private static void appendSingleCommon(StringBuilder builder, String metricKey, MetricName metricName, String value) {
        incrementCounter();
        builder.append(metricKey.toLowerCase());
        String scope = metricName == null ? null : metricName.getScope();
        if (scope == null || scope.isEmpty()) {
            builder.append("{").append(getBrokerLabel()).append("} ").append(value);
        } else {
            String labels = transScopeToLabel(scope);
            builder.append("{").append(getBrokerLabel()).append(",").append(labels).append("} ").append(value);
        }
        builder.append("\n");
    }

    private static String getBrokerLabel() {
        if (brokerLabel == null) {
            synchronized (MetricsCollector.class) {
                if (brokerLabel == null) {
                    brokerLabel = "broker=\"" + brokerId + "\"";
                }
            }
        }
        return brokerLabel;
    }

    private static String transScopeToLabel(String scope) {
        StringBuilder sb = new StringBuilder();
        String[] splitArr = scope.split("\\.");
        for (int i = 0; i < splitArr.length; i++) {
            if (i % 2 == 0) {
                sb.append(splitArr[i]).append("=");
            } else {
                sb.append("\"").append(splitArr[i]).append("\"");
                if (i < splitArr.length - 1) {
                    sb.append(",");
                }
            }
        }
        return sb.toString();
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

    private static void resetCounter() {
        collectMetricsCount.set(0);
    }

    private static void incrementCounter() {
        collectMetricsCount.set(collectMetricsCount.get() + 1);
    }

    public static int collectCounter() {
        return collectMetricsCount.get();
    }

    private static class MetricBean {
        private final MetricName metricName;
        private final Metric metric;
        public MetricBean(MetricName metricName, Metric metric) {
            this.metricName = metricName;
            this.metric = metric;
        }
    }

    public static void initBrokerId(int brokerId) {
        MetricsCollector.brokerId = brokerId;
        MetricsCollector.brokerLabel = null;
    }

    @FunctionalInterface
    private interface Transfer {
        String transfer(Metric metric);
    }


    public static String printCollect() {
        Map<MetricName, Metric> metricMap = KafkaYammerMetrics.defaultRegistry().allMetrics();

        Set<String> abc = new HashSet<>();

        for (Map.Entry<MetricName, Metric> entry : metricMap.entrySet()) {
            MetricName metricName = entry.getKey();
            Metric metric = entry.getValue();
            System.out.println("metricName.getMBeanName() = " + metricName.getMBeanName());
            System.out.println("metricName.getName() = " + metricName.getName());
            System.out.println("metricName.getGroup() = " + metricName.getGroup());
            System.out.println("metricName.getType() = " + metricName.getType());
            System.out.println("metricName.getScope() = " + metricName.getScope());
            System.out.println("metric class name = " + metric.getClass());
            abc.add(metric.getClass().toString());
            System.out.println();
        }

        System.out.println();
        System.out.println();
        System.out.println();
        for (String s : abc) {
            System.out.println(s);
        }

        return "";
    }
}
