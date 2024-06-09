package org.apache.kafka.clients.consumer.federation;

import org.apache.kafka.clients.consumer.ConsumerPartitionAssignor;
import org.apache.kafka.clients.consumer.RangeAssignor;
import org.apache.kafka.common.ClusterChangeHandler;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.message.MetadataResponseData;
import org.apache.kafka.common.protocol.types.RawTaggedField;
import org.apache.kafka.common.requests.MetadataResponse;
import org.apache.kafka.common.utils.LogContext;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class RangeAssignorTest {

    private final ClusterChangeHandler clusterChangeHandler = new ClusterChangeHandler(null, null, new LogContext());

    {
        resetSeq(1);
    }

    private void resetSeq(int seq) {
        MetadataResponseData data = new MetadataResponseData();
        List<RawTaggedField> list = data.unknownTaggedFields();
        if (seq == 1) {
            list.add(new RawTaggedField(1, "kafka1".getBytes(StandardCharsets.UTF_8)));
            list.add(new RawTaggedField(2, "kafka2".getBytes(StandardCharsets.UTF_8)));
        } else {
            list.add(new RawTaggedField(1, "kafka2".getBytes(StandardCharsets.UTF_8)));
            list.add(new RawTaggedField(2, "kafka1".getBytes(StandardCharsets.UTF_8)));
        }
        ByteBuffer byteBuffer = ByteBuffer.allocate(4);
        byteBuffer.putInt(seq);
        list.add(new RawTaggedField(3, byteBuffer.array()));
        MetadataResponse response = new MetadataResponse(data, (short) 9);
        clusterChangeHandler.resetFederationAlias(response);
    }

    @Test
    public void test() {
        RangeAssignor rangeAssignor = new RangeAssignor(clusterChangeHandler);
        Map<String, Integer> partitionsPerTopic = new HashMap<>();
        partitionsPerTopic.put("topic1", 1);
        partitionsPerTopic.put("kafka2.topic1", 1);

        Map<String, ConsumerPartitionAssignor.Subscription> subscriptions = new HashMap<>();
        List<String> topicList = new ArrayList<>();
        topicList.add("topic1");
        topicList.add("kafka2.topic1");
        ConsumerPartitionAssignor.Subscription subscription = new ConsumerPartitionAssignor.Subscription(topicList);
        subscriptions.put("consumer1", subscription);
        subscriptions.put("consumer2", subscription);

        Map<String, List<TopicPartition>> assign = rangeAssignor.assign(partitionsPerTopic, subscriptions);
        System.out.println(assign);
        assertEquals(1, assign.get("consumer1").size());
        assertEquals(1, assign.get("consumer2").size());
    }
}
