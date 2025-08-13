package kafka.metrics;

import com.yammer.metrics.core.Metric;
import com.yammer.metrics.core.MetricName;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.utils.LogContext;
import org.slf4j.Logger;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 用来收集指标的服务
 */
public abstract class AbstractCollector {

    protected static final Logger log = new LogContext().logger(AbstractCollector.class);;

    private static volatile boolean init = false;

    protected static int brokerId = -1;

    private static volatile String brokerLabel = null;

    public static final String selfDefPrefix = "self_def_";

    protected static volatile Cluster cluster = null;

    private static final ThreadLocal<Integer> collectMetricsCount = ThreadLocal.withInitial(() -> 0);

    public String collect() {
        if (!init) {
            throw new IllegalStateException("Metrics collector not initialized");
        }
        return doCollect();
    }

    protected abstract String doCollect();

    protected static void appendSingleSelfDefMetric(StringBuilder builder, String metricKey, String value) {
        appendSingleMetric(builder, selfDefPrefix + metricKey, value);
    }

    protected static void appendBatchSelfDefMetric(StringBuilder builder, String metricKey, List<MetricBean> metricBeans, Transfer transfer) {
        appendBatchMetrics(builder, selfDefPrefix + metricKey, metricBeans, transfer);
    }

    protected static void appendSingleMetric(StringBuilder builder, String metricKey, String value) {
        // 首先拼接定义，例如：# TYPE requestmetrics_localtimems_sum untyped
        appendType(builder, metricKey);
        // 接下来拼接每个指标项的具体内容
        appendSingle(builder, metricKey, null, value);
    }

    protected static void appendBatchMetrics(StringBuilder builder, String metricKey, List<MetricBean> metricBeans,
                                             Transfer transfer) {
        // 首先拼接定义，例如：# TYPE requestmetrics_localtimems_sum untyped
        appendType(builder, metricKey);
        // 接下来拼接每个指标项的具体内容
        appendBatch(builder, metricKey, metricBeans, transfer);
    }

    private static void appendType(StringBuilder builder, String metricKey) {
        builder.append("# TYPE ").append(metricKey.toLowerCase()).append(" ").append(Type.Gauge.name).append("\n");
    }

    private static void appendBatch(StringBuilder builder, String metricKey, List<MetricBean> metricBeans, Transfer transfer) {
        for (MetricBean metricBean : metricBeans) {
            appendSingle(builder, metricKey, metricBean.metricName, transfer.transfer(metricBean.metric));
        }
    }

    private static void appendSingle(StringBuilder builder, String metricKey, MetricName metricName, String value) {
        incrementCounter();
        value = isValidValue(metricKey, value) ? value : "0";
        builder.append(metricKey.toLowerCase());
        String scope = metricName == null ? null : metricName.getScope();
        if (scope == null || scope.isEmpty()) {
            builder.append("{").append(getBrokerLabel()).append("} ").append(value);
        } else {
            String labels = transScopeToLabel(scope, metricName.getMBeanName());
            builder.append("{").append(getBrokerLabel()).append(",").append(labels).append("} ").append(value);
        }
        builder.append("\n");
    }

    private static boolean isValidValue(String metricKey, String value) {
        try {
            new BigDecimal(value);
            return true;
        } catch (NumberFormatException e) {
            log.info("invalid value {}, the metricKey is {}, it will transfer to 0", metricKey, value);
            return false;
        }
    }

    private static String transScopeToLabel(String scope, String mbeanName) {
        StringBuilder sb = new StringBuilder();
        Map<String, String> map = transMbeanNameToMap(mbeanName);
        String[] splitArr = scope.split("\\.");
        for (int i = 0; i < splitArr.length; i++) {
            if (i % 2 == 0) {
                // append key
                String key = splitArr[i];
                sb.append(formatToPrometheus(key)).append("=");

                // append value
                String value = "";
                if (map.containsKey(key)) {
                    value = map.get(key);
                }
                sb.append("\"").append(value).append("\",");
            }
        }

        if (sb.length() > 0) {
            sb.deleteCharAt(sb.length() - 1);
        }
        return sb.toString();
    }

    private static Map<String, String> transMbeanNameToMap(String mbeanName) {
        Map<String, String> map = new HashMap<>();
        String[] split = mbeanName.split(",");
        for (String element : split) {
            String[] keyAndValue = element.split("=");
            if (keyAndValue.length == 2) {
                map.put(keyAndValue[0], keyAndValue[1]);
            }
        }
        return map;
    }

    private static String getBrokerLabel() {
        if (brokerLabel == null) {
            synchronized (AbstractCollector.class) {
                if (brokerLabel == null) {
                    brokerLabel = "broker=\"" + brokerId + "\"";
                }
            }
        }
        return brokerLabel;
    }

    public static synchronized void reset(Cluster cluster) {
        collectMetricsCount.set(0);
        AbstractCollector.cluster = cluster;
    }

    private static void incrementCounter() {
        collectMetricsCount.set(collectMetricsCount.get() + 1);
    }

    public static int collectCounter() {
        return collectMetricsCount.get();
    }

    protected static String formatToPrometheus(String metricKey) {
        if (metricKey == null || metricKey.isEmpty()) {
            return metricKey;
        }
        return metricKey
                .replaceAll("-", "_")
                .toLowerCase();
    }

    public static class MetricBean {
        protected final MetricName metricName;
        protected final Metric metric;
        public MetricBean(MetricName metricName, Metric metric) {
            this.metricName = metricName;
            this.metric = metric;
        }
        public MetricName getMetricName() {
            return metricName;
        }
        public Metric getMetric() {
            return metric;
        }
    }

    public static void init(int brokerId) {
        if (!init) {
            AbstractCollector.brokerId = brokerId;
            AbstractCollector.brokerLabel = null;
            init = true;
        }
    }

    @FunctionalInterface
    protected interface Transfer {
        String transfer(Metric metric);

    }
    protected enum Type {
        Gauge("gauge"),
        Counter("counter"),
        Histogram("histogram"),
        Untyped("untyped");

        Type(String name) {
            this.name = name;
        }
        public final String name;
    }
}
