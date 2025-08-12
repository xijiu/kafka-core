package kafka.metrics.converter;

import kafka.metrics.AbstractCollector;

import java.util.List;

public interface Converter {
    String metricKey();
    List<AbstractCollector.MetricBean> convert(List<AbstractCollector.MetricBean> beanList);
}
