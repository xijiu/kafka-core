package org.apache.kafka.clients.producer.federation;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

import java.nio.ByteBuffer;
import java.util.Date;
import java.util.Properties;
import java.util.Timer;
import java.util.TimerTask;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

public class ProducerTest1 {
    private final String bootstrapConfig;
    private final String topic;

    protected ProducerTest1(String bootstrapConfig, String topic) {
        this.bootstrapConfig = bootstrapConfig;
        this.topic = topic;
    }

    public static void main(String[] args) throws Exception {
        ProducerTest1 performanceTest = new ProducerTest1("127.0.0.1:9092,127.0.0.1:9093", "topic6");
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
                Future<RecordMetadata> future = kafkaProducer.send(new ProducerRecord<>(topic, "6"));
                try {
                    future.get();
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }

                System.out.println(new Date() + ":  send one msg " + index.incrementAndGet());
            }
        }, 0, 1);
    }

    private Properties getCommonProperties() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapConfig);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, "163840");
        props.put(ProducerConfig.LINGER_MS_CONFIG, "1000");
//        ConsumerPerformanceTest.addSASL(props);
        return props;
    }
}
