package kafka.metrics;

import org.apache.kafka.common.utils.LogContext;
import org.slf4j.Logger;

import javax.management.Attribute;
import javax.management.AttributeList;
import javax.management.MBeanServer;
import javax.management.ObjectName;
import javax.management.openmbean.CompositeData;
import java.lang.management.ManagementFactory;
import java.util.List;

/**
 * 用来收集指标的服务
 */
public class MetricsBasicCollector extends AbstractCollector {

    private static final Logger log = initLog();

    private static final Collector[] collectors = {
            new MemoryCollector(), new CpuCollector()
    };

    /**
     * 收集基础指标，即cpu、memory
     */
    @Override
    protected String doCollect() {
        StringBuilder builder = new StringBuilder();
        for (Collector collector : collectors) {
            try {
                collector.collect(builder);
            } catch (Exception e) {
                log.error("failed to collect basic metrics {}", collector.getClass().getName(), e);
            }
        }
        return builder.toString();
    }

    private static class MemoryCollector implements Collector {
        @Override
        public void collect(StringBuilder builder) throws Exception {
            ObjectName objectName = new ObjectName("java.lang:type=Memory");
            MBeanServer mbs = ManagementFactory.getPlatformMBeanServer();
            CompositeData compositeData = (CompositeData) mbs.getAttribute(objectName, "HeapMemoryUsage");
            Object used = compositeData.get("used");
            Object committed = compositeData.get("committed");
            String memoryRate = String.format("%.5f", ((Long) used).doubleValue() / ((Long) committed).doubleValue());

            // 堆内存使用大小
            appendSingleSelfDefMetric(builder, "memory_heap_used_size", String.valueOf(used));
            // 堆内存最大大小
            appendSingleSelfDefMetric(builder, "memory_heap_max_size", String.valueOf(committed));
            // 堆内存使用率
            appendSingleSelfDefMetric(builder, "memory_heap_usage", memoryRate);
        }
    }

    private static class CpuCollector implements Collector {
        private static final String[] cpuCollectAttrs = {"ProcessCpuLoad", "AvailableProcessors"};

        @Override
        public void collect(StringBuilder builder) throws Exception {
            MBeanServer mbs = ManagementFactory.getPlatformMBeanServer();
            ObjectName mbeanName = new ObjectName("java.lang:type=OperatingSystem");
            AttributeList attributeList = mbs.getAttributes(mbeanName, cpuCollectAttrs);
            List<Attribute> attributes = attributeList.asList();
            Object cpu = attributes.get(0).getValue();
            Object availableProcessors = attributes.get(1).getValue();
            String cpuRate = formatDouble((double) cpu * (int) availableProcessors * 100);

            // 正常的cpu使用率，如果是4核的，那么使用率最高 400%
            appendSingleSelfDefMetric(builder, "cpu_usage", cpuRate);
            // jvm cpu使用率，最高100%
            appendSingleSelfDefMetric(builder, "cpu_usage_limit_100", formatDouble((double) cpu));
        }
    }

    private interface Collector {
        void collect(StringBuilder builder) throws Exception;
    }

    private static String formatDouble(double val) {
        return String.format("%.2f", val);
    }

    private static Logger initLog() {
        LogContext logContext = new LogContext("[metrics collect] ");
        return logContext.logger(MetricsBasicCollector.class);
    }
}
