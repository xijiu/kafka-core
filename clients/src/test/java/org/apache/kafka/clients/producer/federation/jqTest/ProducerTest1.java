package org.apache.kafka.clients.producer.federation.jqTest;

import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;

import java.nio.ByteBuffer;
import java.util.Date;
import java.util.Properties;
import java.util.Timer;
import java.util.TimerTask;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

public class ProducerTest1 {
    private final String bootstrapConfig;
    private final String topic;
    private static final int partitions = 3;

    protected ProducerTest1(String bootstrapConfig, String topic) {
        this.bootstrapConfig = bootstrapConfig;
        this.topic = topic;
    }

    public static void main(String[] args) throws Exception {
        ProducerTest2 performanceTest = new ProducerTest2("127.0.0.1:9092", "consumer-subscribe-topic");
        performanceTest.produce();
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
                Future<RecordMetadata> future = kafkaProducer.send(new ProducerRecord<>(topic, partition, null, String.format("KAFKA2: test message to TOPIC: %s, PARTITION: %d", topic, partition)));
                try {
                    RecordMetadata recordMetadata = future.get();
                    System.out.println(new Date() + ":  send one msg " + index + " TOPIC: " + topic + " PARTITION: " + recordMetadata.partition() + " OFFSET: " + recordMetadata.offset());
                    index.incrementAndGet();
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }
        }, 0, 200);
    }

    private Properties getCommonProperties() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapConfig);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, "163840");
        props.put(ProducerConfig.LINGER_MS_CONFIG, "400");
        props.put(ProducerConfig.PARTITIONER_CLASS_CONFIG, RoundRobinPartitioner.class.getName());
//        ConsumerPerformanceTest.addSASL(props);
        return props;
    }
}
