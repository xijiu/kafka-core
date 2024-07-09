package org.apache.kafka.clients.consumer.federation.jqTest;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.Common;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.record.MM2;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.utils.ByteUtils;

import java.time.Duration;
import java.util.*;

public class ConsumerSubscribeTest1 {

    private final String bootstrapConfig;

    private final String topic;

    protected ConsumerSubscribeTest1(String bootstrapConfig, String topic) {
        this.bootstrapConfig = bootstrapConfig;
        this.topic = topic;
    }

    public static void main(String[] args) {
        ConsumerSubscribeTest1 consumerSubscribeTest1 = new ConsumerSubscribeTest1("127.0.0.1:9092", "three-partition-topic");
        consumerSubscribeTest1.consume();
    }


    //  1 每次拉取的消息数+耗时
    private void consume() {
        KafkaConsumer<String, String> kafkaConsumer = new KafkaConsumer<>(getCommonProperties());
        List<String> topicList = new ArrayList<>(Arrays.asList(topic.split(",")));

        kafkaConsumer.subscribe(topicList, new ConsumerRebalanceListener() {
            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                System.out.println("rebalance occurs ==> onPartitionsRevoked, partitions are " + partitions);
            }

            @Override
            public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                System.out.println("rebalance occurs ==> onPartitionsAssigned, partitions are " + partitions);
            }
        });

        while (true) {
            ConsumerRecords<String, String> records = kafkaConsumer.poll(Duration.ofSeconds(1));
            System.out.println(new Date() + ": consume msg number is: " + records.count());
            for (ConsumerRecord<String, String> record : records) {
                String realPartition = getRealPartition(bootstrapConfig, record.partition());
                System.out.printf("消费kafka1集群上的消息：message body: %s, topic: %s, partition: %s, offset: %d \n", record.value(), record.topic(), realPartition, record.offset());
                record.headers().forEach(header -> {
                    if (header.key().equals(MM2.sourceOffsetHeaderKey)) {
                        System.out.println("source offset is: " + ByteUtils.bytesToLong(header.value()));
                    }
                });
            }
            kafkaConsumer.commitSync();
            Common.sleepSecond(2);
            System.out.println("current subscription topics are: " + kafkaConsumer.subscription());
        }
    }

    private String getRealPartition(String cluster, int partition) {
        if (cluster.contains("9092")) {
            String realPartition = partition % 2 == 0 ? "Local-partition-" + partition / 2 : "cluster2-partition-" + (partition - 1) / 2;
            return realPartition;
        }
        if (cluster.contains("9093")) {
            String realPartition = partition % 2 == 1 ? "Local-partition-" + (partition - 1) / 2 : "cluster1-partition-" + partition / 2;
            return realPartition;
        }
        return "check real partition again";
    }

    private Properties getCommonProperties() {
        Properties props = new Properties();
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "SubscribeTestConsumerGroup");
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapConfig);
        props.put(ConsumerConfig.CLIENT_DNS_LOOKUP_CONFIG, "use_all_dns_ips");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, "false");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "6");
        props.put(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, "2000");
        props.put(ConsumerConfig.FETCH_MAX_BYTES_CONFIG, "40960");
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, "consumer-192.168.1.1-affinity");
//        props.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "600000");
        return props;
    }
}
