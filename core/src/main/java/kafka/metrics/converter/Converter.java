package kafka.metrics.converter;

import kafka.metrics.AbstractCollector;
import org.apache.kafka.common.Cluster;

import java.util.List;

public interface Converter {

    /**
     * 源metric key
     */
    String originMetricKey();

    /**
     * 转换后的metric key
     */
    String convertMetricKey();

    /**
     * 列表转换
     */
    List<AbstractCollector.MetricBean> convert(List<AbstractCollector.MetricBean> beanList, Cluster cluster, int currentBrokerId);
}
