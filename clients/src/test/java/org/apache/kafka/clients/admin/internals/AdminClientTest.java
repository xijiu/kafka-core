package org.apache.kafka.clients.admin.internals;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ListTopicsResult;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Properties;
import java.util.Set;

public class AdminClientTest {

    public static void main(String[] args) throws Exception {
        AdminClient adminClient = AdminClient.create(getCommonProperties());
        List<String> topics = new ArrayList<>();
//        topics.add("topic2");
        topics.add("__consumer_offset");
        Collection<TopicDescription> collection = adminClient.describeTopics(topics).all().get().values();
        System.out.println(collection);

//        ListTopicsResult listTopicsResult = sourceAdminClient.listTopics();
//        System.out.println(listTopicsResult);
//        System.out.println(listTopicsResult.names().get());
//        System.out.println(listTopicsResult.names().get().size());
//
//
//        listTopicsResult = sourceAdminClient.listTopics();
//        System.out.println(listTopicsResult);
//        System.out.println(listTopicsResult.names().get());
//        System.out.println(listTopicsResult.names().get().size());
    }

    private static Properties getCommonProperties() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9093");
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
