package org.apache.kafka.clients.consumer.federation;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.Common;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.record.MM2;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.utils.ByteUtils;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.Properties;

public class ConsumerAssignTest1 {

    private final String bootstrapConfig;

    private final String topic;

    protected ConsumerAssignTest1(String bootstrapConfig, String topic) {
        this.bootstrapConfig = bootstrapConfig;
        this.topic = topic;
    }

    public static void main(String[] args) {
        ConsumerAssignTest1 consumerSubscribeTest1 = new ConsumerAssignTest1("127.0.0.1:9092,127.0.0.1:9093", "topicA");
        consumerSubscribeTest1.consume();
    }


    //  1 每次拉取的消息数+耗时
    private void consume() {
        KafkaConsumer<String, String> kafkaConsumer = new KafkaConsumer<>(getCommonProperties());
        List<String> topicList = new ArrayList<>(Arrays.asList(topic.split(",")));
        System.out.println("topicList is: " + topicList);

        TopicPartition topicPartition = new TopicPartition(topic, 0);
        kafkaConsumer.assign(Collections.singletonList(topicPartition));
        kafkaConsumer.seek(topicPartition, 0);

        while (true) {
            ConsumerRecords<String, String> records = kafkaConsumer.poll(Duration.ofSeconds(1));
            System.out.println(new Date() + ": consume msg number is: " + records.count());
            for (ConsumerRecord<String, String> record : records) {
                long sourceOffset = -1L;
                Header header = record.headers().lastHeader(MM2.sourceOffsetHeaderKey);
                if (header != null && header.value() != null) {
                    sourceOffset = ByteUtils.bytesToLong(header.value());
                }
                System.out.printf("topic partition: %s-%d, msg body [%s] (with offset %d), source offset %d %n", record.topic(), record.partition(), record.value(), record.offset(), sourceOffset);
            }
            kafkaConsumer.commitSync();
            Common.sleepSecond(3);
        }
    }

    private Properties getCommonProperties() {
        Properties props = new Properties();
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "AssignTestConsumerGroup");
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapConfig);
        props.put(ConsumerConfig.CLIENT_DNS_LOOKUP_CONFIG, "use_all_dns_ips");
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
