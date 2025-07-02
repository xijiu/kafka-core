package org.apache.kafka.clients.consumer.jqTest;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.*;

public class ConsumerSubscribeTest1 {

    private final String bootstrapConfig;

    private final String topic;

    protected ConsumerSubscribeTest1(String bootstrapConfig, String topic) {
        this.bootstrapConfig = bootstrapConfig;
        this.topic = topic;
    }

    public static void main(String[] args)throws InterruptedException {
        ConsumerSubscribeTest1 consumerSubscribeTest1 = new ConsumerSubscribeTest1("10.253.246.30:9095,10.253.246.27:9095,10.253.246.26:9095", "topic1");
        consumerSubscribeTest1.consume();
    }


    //  1 每次拉取的消息数+耗时
    private void consume()throws InterruptedException {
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
		long start = System.currentTimeMillis();
        while (true) {
            ConsumerRecords<String, String> records = kafkaConsumer.poll(Duration.ofSeconds(1));
            System.out.println(new Date() + ": consume msg number is: " + records.count());
            for (ConsumerRecord<String, String> record : records) {
                String realPartition = getRealPartition(bootstrapConfig, record.partition());
//                System.out.printf("消费kafka1集群上的消息：message body: %s, topic: %s, partition: %s, offset: %d \n", record.value(), record.topic(), realPartition, record.offset());
                System.out.printf("消费kafka1集群上的消息：message body: %s, topic: %s, partition: %s, offset: %d \n", record.value(), record.topic(), record.partition(), record.offset());
            }
//            kafkaConsumer.commitSync();
//			System.out.println("同步提交位点 --------------------------------");
			Thread.sleep(1000);
//            System.out.println("current subscription topics are: " + kafkaConsumer.subscription());
//			if (System.currentTimeMillis() - start > 20_000) {
//				System.out.println("关闭consumer");
//				kafkaConsumer.close();
//			}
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
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
		props.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, "5000");
        props.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, "false");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "1000");
        props.put(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, "2000");
        props.put(ConsumerConfig.FETCH_MAX_BYTES_CONFIG, "10000");
//		props.put(ConsumerConfig.CLIENT_ID_CONFIG, "test-consumer-subscribe-1");
//        props.put(ConsumerConfig.CLIENT_ID_CONFIG, "consumer-test-1");
//        props.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "600000");
        return props;
    }
}
