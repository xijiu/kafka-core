package org.apache.kafka.clients.consumer.federation.jqTest;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.*;
import org.apache.kafka.common.record.*;
import org.apache.kafka.common.serialization.*;
import org.apache.kafka.common.utils.*;

import java.time.*;
import java.util.*;

public class ConsumerAssignTest1 {

    private final String bootstrapConfig;
    private final String topic;
    private final int[] assignedPartitions;

    protected ConsumerAssignTest1(String bootstrapConfig, String topic, int[] partitions) {
        this.bootstrapConfig = bootstrapConfig;
        this.topic = topic;
        this.assignedPartitions = partitions;
    }

    public static void main(String[] args) {
        ConsumerAssignTest1 consumerAssignTest1 = new ConsumerAssignTest1("127.0.0.1:9092,127.0.0.1:9093", "single-partition-topic", new int[]{0, 1});
        consumerAssignTest1.consume();
    }


    //  1 每次拉取的消息数+耗时
    private void consume() {
        KafkaConsumer<String, String> kafkaConsumer = new KafkaConsumer<>(getCommonProperties());
        List<TopicPartition> topicPartitions = new ArrayList<>();
        for (int assignedPartition : assignedPartitions) {
            topicPartitions.add(new TopicPartition(topic, assignedPartition));
        }
        kafkaConsumer.assign(topicPartitions);
        kafkaConsumer.seek(topicPartitions.get(0), 100);
        kafkaConsumer.seek(topicPartitions.get(1), 50);

        while (true) {
            ConsumerRecords<String, String> records = kafkaConsumer.poll(Duration.ofSeconds(1));
            System.out.println(new Date() + ": consume msg number is: " + records.count());
            for (ConsumerRecord<String, String> record : records) {
                System.out.printf("消费kafka1集群上的消息：message body: %s, topic: %s, partition: %d, offset: %d \n", record.value(), record.topic(), record.partition(), record.offset());
                record.headers().forEach(header -> {
                    if (header.key().equals(MM2.sourceOffsetHeaderKey)) {
                        System.out.println("source offset is: " + ByteUtils.bytesToLong(header.value()));
                    }
                });
            }
//            kafkaConsumer.commitSync();
            Common.sleepSecond(2);
        }
    }

    private Properties getCommonProperties() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapConfig);
        props.put(ConsumerConfig.CLIENT_DNS_LOOKUP_CONFIG, "use_all_dns_ips");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, "false");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "5");
        props.put(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, "200");
        props.put(ConsumerConfig.FETCH_MAX_BYTES_CONFIG, "40960");
        return props;
    }
}
