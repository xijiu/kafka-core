package org.apache.kafka.clients.producer.jqTest;

import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;

import java.nio.ByteBuffer;
import java.util.Date;
import java.util.Properties;
import java.util.Timer;
import java.util.TimerTask;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

public class ProducerTest2 {
    private final String bootstrapConfig;
    private final String topic;
    private final int partitions;

    protected ProducerTest2(String bootstrapConfig, String topic, int partitions) {
        this.bootstrapConfig = bootstrapConfig;
        this.topic = topic;
        this.partitions = partitions;
    }

    public static void main(String[] args) throws Exception {
        ProducerTest2 producerTest2 = new ProducerTest2("10.253.246.30:9095,10.253.246.27:9095,10.253.246.26:9095", "topic2", 12);
        producerTest2.produce();
    }


    public void produce() throws Exception {
        KafkaProducer<String, String> kafkaProducer = new KafkaProducer<>(getCommonProperties());
        ByteBuffer byteBuffer = ByteBuffer.allocate(1048000);
        String msg = new String(byteBuffer.array());


        AtomicInteger index = new AtomicInteger();
        Timer timer = new Timer();
        timer.scheduleAtFixedRate(new TimerTask() {
            @Override
            public void run() {
                System.out.println("begin send");
                int partition = index.get() % partitions;
                Future<RecordMetadata> future = kafkaProducer.send(new ProducerRecord<>(topic, partition, null, "__cluster2_" + index.get()));
                try {
                    RecordMetadata recordMetadata = future.get();
                    System.out.println(new Date() + ": TOPIC: " + topic + " PARTITION: " + recordMetadata.partition() + " OFFSET: " + recordMetadata.offset());
                    index.incrementAndGet();
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }
        }, 0, 500);
    }

    private Properties getCommonProperties() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapConfig);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, "163840");
        props.put(ProducerConfig.LINGER_MS_CONFIG, "200");
        props.put(ProducerConfig.PARTITIONER_CLASS_CONFIG, RoundRobinPartitioner.class.getName());
//		props.put(ProducerConfig.CLIENT_ID_CONFIG, "test-producer-2");
//        ConsumerPerformanceTest.addSASL(props);
        return props;
    }
}
