package org.apache.kafka.clients.consumer.federation.inner;

import org.apache.kafka.common.ClusterChangeHandler;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.message.MetadataResponseData;
import org.apache.kafka.common.protocol.types.RawTaggedField;
import org.apache.kafka.common.requests.MetadataResponse;
import org.apache.kafka.common.utils.LogContext;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class UserAndRealTopicPartitionTest {

    private ClusterChangeHandler clusterChangeHandler = new ClusterChangeHandler(null, null, new LogContext());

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
    public void userToRealTest() {
        resetSeq(1);
        TopicPartition tp = new TopicPartition("topicA", 0);
        TopicPartition realTopicPartition = clusterChangeHandler.transUserToRealTopicPartition(tp);
        System.out.println(realTopicPartition);
        assertEquals("topicA", realTopicPartition.topic());
        assertEquals(0, realTopicPartition.partition());

        TopicPartition tp2 = new TopicPartition("topicA", 10);
        TopicPartition realTopicPartition2 = clusterChangeHandler.transUserToRealTopicPartition(tp2);
        System.out.println(realTopicPartition2);
        assertEquals("topicA", realTopicPartition2.topic());
        assertEquals(5, realTopicPartition2.partition());

        TopicPartition tp3 = new TopicPartition("topicA", 3);
        TopicPartition realTopicPartition3 = clusterChangeHandler.transUserToRealTopicPartition(tp3);
        System.out.println(realTopicPartition3);
        assertEquals("kafka2.topicA", realTopicPartition3.topic());
        assertEquals(1, realTopicPartition3.partition());

        TopicPartition tp4 = new TopicPartition("kafka2.topicA", 1);
        TopicPartition realTopicPartition4 = clusterChangeHandler.transUserToRealTopicPartition(tp4);
        System.out.println(realTopicPartition4);
        assertEquals("kafka2.topicA", realTopicPartition4.topic());
    }

    @Test
    public void realToUserTest() {
        resetSeq(1);
        TopicPartition tp = new TopicPartition("topicA", 0);
        TopicPartition realTopicPartition = clusterChangeHandler.transRealToUserTopicPartition(tp);
        System.out.println(realTopicPartition);
        assertEquals("topicA", realTopicPartition.topic());
        assertEquals(0, realTopicPartition.partition());

        TopicPartition tp2 = new TopicPartition("kafka2.topicA", 2);
        TopicPartition realTopicPartition2 = clusterChangeHandler.transRealToUserTopicPartition(tp2);
        System.out.println(realTopicPartition2);
        assertEquals("topicA", realTopicPartition2.topic());
        assertEquals(5, realTopicPartition2.partition());

        TopicPartition tp3 = new TopicPartition("topicA", 2);
        TopicPartition realTopicPartition3 = clusterChangeHandler.transRealToUserTopicPartition(tp3);
        System.out.println(realTopicPartition3);
        assertEquals("topicA", realTopicPartition3.topic());
        assertEquals(4, realTopicPartition3.partition());

        resetSeq(2);
        TopicPartition tp4 = new TopicPartition("topicA", 0);
        TopicPartition realTopicPartition4 = clusterChangeHandler.transRealToUserTopicPartition(tp4);
        System.out.println(realTopicPartition4);
        assertEquals("topicA", realTopicPartition4.topic());
        assertEquals(1, realTopicPartition4.partition());

        TopicPartition tp5 = new TopicPartition("kafka1.topicA", 2);
        TopicPartition realTopicPartition5 = clusterChangeHandler.transRealToUserTopicPartition(tp5);
        System.out.println(realTopicPartition5);
        assertEquals("topicA", realTopicPartition5.topic());
        assertEquals(4, realTopicPartition5.partition());

        TopicPartition tp6 = new TopicPartition("topicA", 2);
        TopicPartition realTopicPartition6 = clusterChangeHandler.transRealToUserTopicPartition(tp6);
        System.out.println(realTopicPartition6);
        assertEquals("topicA", realTopicPartition6.topic());
        assertEquals(5, realTopicPartition6.partition());
    }
}
