package org.apache.kafka.clients.consumer.seek;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.utils.LogContext;
import org.slf4j.Logger;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Properties;

public class DemoConsumerSeek {
    private static final LogContext logContext = new LogContext("[DemoConsumerSeek] ");
    private static final Logger log = logContext.logger(DemoConsumerSeek.class);


    private final String bootstrapConfig;

    private final String topic;

    protected DemoConsumerSeek(String bootstrapConfig, String topic) {
        this.bootstrapConfig = bootstrapConfig;
        this.topic = topic;
    }

    public static void main(String[] args) throws Exception {
        DemoConsumerSeek demoConsumerSeek = new DemoConsumerSeek("localhost:9092", "topic2");
        demoConsumerSeek.consume();
    }


    //  1 每次拉取的消息数+耗时
    public void consume() throws Exception {
        KafkaConsumer<String, String> kafkaConsumer = new KafkaConsumer<>(getCommonProperties());
        List<TopicPartition> topicPartitionList = new ArrayList<>();
        topicPartitionList.add(new TopicPartition(topic, 0));
        kafkaConsumer.assign(topicPartitionList);

        while (true) {
            ConsumerRecords<String, String> records = businessPoll(kafkaConsumer);
            System.out.println(new Date() + ": consume msg number is: " + records.count());
            for (ConsumerRecord<String, String> record : records) {
                System.out.println(record.offset() + " ::: " + record.value());
            }
            kafkaConsumer.commitAsync();
            Thread.sleep(2000);
        }
    }

    private ConsumerRecords<String, String> businessPoll(KafkaConsumer<String, String> kafkaConsumer) {
        try {
            return kafkaConsumer.poll(Duration.ofSeconds(1));
        } catch (KafkaException e) {
            if (isCrcCheckFailed(e)) {
                // 这里注意，不是每次执行一次跳过后，就能真正跳过这条记录，主要看当前有问题的RecordBatch装载了几条消息
                // 如果只存放了一条，那么直接跳过一次就行。如果存放了10条，可能需要跳过10次
                skipToNextPosition(kafkaConsumer, e);
                return ConsumerRecords.empty();
            } else {
                throw new RuntimeException(e);
            }
        }
    }

    /**
     * 1. 因为一次poll动作可能拉取多个partition的数据，我们是不知道具体哪个partition的crc异常了，而具体的报错信息如下：
     * Record batch for partition topic-0 at offset 100 is invalid, cause: ...
     * 只能通过截取“topic-0”来获取
     * 2. 其次，seek的position不要从日志中获取，因为一个batch可能包含多条记录，从100切换到101，命中的可能还是这条batch，而日志只是打印的
     * batch的beginPosition
     *
     */
    private void skipToNextPosition(KafkaConsumer<String, String> kafkaConsumer, KafkaException e) {
        TopicPartition topicPartition = assembleTopicPartition(e);
        long position = kafkaConsumer.position(topicPartition);
        kafkaConsumer.seek(topicPartition, position + 1);
        log.warn("crc exception occur, seek partition {} to new position {}", topicPartition, (position + 1));
    }

    private TopicPartition assembleTopicPartition(KafkaException e) {
        String message = e.getCause().getMessage();
        int beginOffset = "Record batch for partition".length();
        int endOffset = message.indexOf("at offset");
        String partitionStr = message.substring(beginOffset, endOffset).trim();
        int index = partitionStr.lastIndexOf("-");
        String topic = partitionStr.substring(0, index);
        String partitionNum = partitionStr.substring(index + 1);
        return new TopicPartition(topic, Integer.parseInt(partitionNum));
    }

    /**
     * 判断是否发生了crc异常比较尴尬，在consumer内部扔出来的是CorruptRecordException异常，但是被封装为KafkaException返回，
     * 因此我们如法从异常类型来进行对比，而CorruptRecordException异常的msg如下：
     * “Record is corrupt (stored crc = 123, computed crc = 321)”  ==> 截止到现在最新的3.7.0版本，依然是这样定义
     * 因此我们只能通过解析字符串来判断，如果异常信息包含了：
     * 1. Record is corrupt
     * 2. stored crc
     * 3. computed crc
     * 那么可以认定是发生了CRC校验异常
     *
     * @param e 异常
     * @return  当前异常是否是发生了 CorruptRecordException
     */
    private boolean isCrcCheckFailed(KafkaException e) {
        String message = e.getCause().getMessage();
        boolean isCrcException = message != null
                && message.contains("Record is corrupt")
                && message.contains("stored crc")
                && message.contains("computed crc");
        log.info("check crc exception, exception content {}, is crc exception {}", message, isCrcException);
        return isCrcException;
    }

    private Properties getCommonProperties() {
        Properties props = new Properties();
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "PerformanceTest2");
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapConfig);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, "false");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "1");
        props.put(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, "1");
        props.put(ConsumerConfig.FETCH_MAX_BYTES_CONFIG, "1");
        return props;
    }
}


