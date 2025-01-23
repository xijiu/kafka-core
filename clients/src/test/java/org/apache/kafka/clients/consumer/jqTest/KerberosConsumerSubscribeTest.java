package org.apache.kafka.clients.consumer.jqTest;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.*;

public class KerberosConsumerSubscribeTest {

    private final String bootstrapConfig;

    private final String topic;

    protected KerberosConsumerSubscribeTest(String bootstrapConfig, String topic) {
        this.bootstrapConfig = bootstrapConfig;
        this.topic = topic;
    }

    public static void main(String[] args)throws InterruptedException {
        KerberosConsumerSubscribeTest consumerSubscribeTest1 = new KerberosConsumerSubscribeTest("kafka-eecq3jn1ot-0-0:9095,kafka-eecq3jn1ot-1-0:9095,kafka-eecq3jn1ot-2-0:9095", "one_partition_topic");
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
        while (true) {
            ConsumerRecords<String, String> records = kafkaConsumer.poll(Duration.ofSeconds(1));
            System.out.println(new Date() + ": consume msg number is: " + records.count());
            for (ConsumerRecord<String, String> record : records) {
                System.out.printf("消费消息：message body: %s, topic: %s, partition: %s, offset: %d \n", record.value(), record.topic(), record.partition(), record.offset());
            }
			Thread.sleep(500);
        }
    }

    private Properties getCommonProperties() {
        Properties props = new Properties();
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "KerberosTestConsumerGroup");
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapConfig);
        props.put(ConsumerConfig.CLIENT_DNS_LOOKUP_CONFIG, "use_all_dns_ips");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
		props.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, "5000");
        props.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, "false");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "6");
        props.put(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, "2000");
        props.put(ConsumerConfig.FETCH_MAX_BYTES_CONFIG, "4000");
		
		// 配置Kerberos
		props.put("security.protocol", "SASL_PLAINTEXT");
		props.put("sasl.mechanism", "GSSAPI"); //,SCRAM-SHA-512
		props.put("sasl.kerberos.service.name", "kafka");
	    System.setProperty("java.security.krb5.conf", "/Users/sean/Documents/cecloud/kafka/kafka-kerberos/aliyun/krb5.conf");
		System.setProperty("java.security.auth.login.config", "/Users/sean/Documents/cecloud/kafka/kafka-kerberos/aliyun/kafka-client-jaas.conf");
        System.setProperty("sun.security.krb5.debug", "true");
        return props;
    }
}
