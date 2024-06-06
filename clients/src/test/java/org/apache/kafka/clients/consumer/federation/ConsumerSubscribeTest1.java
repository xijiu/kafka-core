package org.apache.kafka.clients.consumer.federation;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.Common;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Date;
import java.util.List;
import java.util.Properties;

public class ConsumerSubscribeTest1 {

    private final String bootstrapConfig;

    private final String topic;

    protected ConsumerSubscribeTest1(String bootstrapConfig, String topic) {
        this.bootstrapConfig = bootstrapConfig;
        this.topic = topic;
    }

    public static void main(String[] args) {
        ConsumerSubscribeTest1 consumerSubscribeTest1 = new ConsumerSubscribeTest1("127.0.0.1:9092", "topic7");
        consumerSubscribeTest1.consume();
    }


    //  1 每次拉取的消息数+耗时
    private void consume() {
        KafkaConsumer<String, String> kafkaConsumer = new KafkaConsumer<>(getCommonProperties());
        List<String> topicList = new ArrayList<>(Arrays.asList(topic.split(",")));
        System.out.println("topicList is: " + topicList);

//        kafkaConsumer.assign(Lists.newArrayList(new TopicPartition(topic, 0)));
        kafkaConsumer.subscribe(topicList, new ConsumerRebalanceListener() {
            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                System.out.println("occur rebalance ==> onPartitionsRevoked, partitions are " + partitions);
            }

            @Override
            public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                System.out.println("occur rebalance ==> onPartitionsAssigned, partitions are " + partitions);
            }
        });

        while (true) {
            ConsumerRecords<String, String> records = kafkaConsumer.poll(Duration.ofSeconds(1));
            System.out.println(new Date() + ": consume msg number is: " + records.count());
            for (ConsumerRecord<String, String> record : records) {
                System.out.println(record.topic() + "-" + record.partition() + ", msg body: " + record.value());
            }
            kafkaConsumer.commitSync();
            Common.sleepSecond(3);
            System.out.println("current subscription topics are: " + kafkaConsumer.subscription());
        }
    }

    private Properties getCommonProperties() {
        Properties props = new Properties();
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "ProducerPerformanceTest2");
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapConfig);
        props.put(ConsumerConfig.CLIENT_DNS_LOOKUP_CONFIG, "use_all_dns_ips");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, "false");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "1");
        props.put(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, "100");
        props.put(ConsumerConfig.FETCH_MAX_BYTES_CONFIG, "100");
//        props.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "600000");
        return props;
    }
}
