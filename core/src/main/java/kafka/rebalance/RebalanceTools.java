package kafka.rebalance;

import org.apache.kafka.clients.consumer.ConsumerPartitionAssignor;
import org.apache.kafka.clients.consumer.internals.ConsumerProtocol;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.message.SyncGroupRequestData;
import org.apache.kafka.common.utils.Utils;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class RebalanceTools {

    public static Map<String, byte[]> protocolTrans(Map<String, Set<TopicPartition>> assignments) {
        // key memeberId, val
        Map<String, ConsumerPartitionAssignor.Assignment> assignmentMap = new HashMap<>();
        for (Map.Entry<String, Set<TopicPartition>> assignmentEntry : assignments.entrySet()) {
            assignmentMap.put(assignmentEntry.getKey(), new ConsumerPartitionAssignor.Assignment(new ArrayList<>(assignmentEntry.getValue())));
        }


        Map<String, ByteBuffer> groupAssignment = new HashMap<>();
        for (Map.Entry<String, ConsumerPartitionAssignor.Assignment> assignmentEntry : assignmentMap.entrySet()) {
            ByteBuffer buffer = ConsumerProtocol.serializeAssignment(assignmentEntry.getValue());
            groupAssignment.put(assignmentEntry.getKey(), buffer);
        }

        List<SyncGroupRequestData.SyncGroupRequestAssignment> groupAssignmentList = new ArrayList<>();
        for (Map.Entry<String, ByteBuffer> assignment : groupAssignment.entrySet()) {
            groupAssignmentList.add(new SyncGroupRequestData.SyncGroupRequestAssignment()
                    .setMemberId(assignment.getKey())
                    .setAssignment(Utils.toArray(assignment.getValue()))
            );
        }

        Map<String, byte[]> resultMap = new HashMap<>();
        for (SyncGroupRequestData.SyncGroupRequestAssignment assignment : groupAssignmentList) {
            resultMap.put(assignment.memberId(), assignment.assignment());
        }

        return resultMap;
    }

    public static Set<TopicPartition> transByteToTopicPartitions(Map<String, byte[]> requestMap) {
        Set<TopicPartition> resultSet = new HashSet<>();
        if (requestMap == null || requestMap.isEmpty()) {
            return resultSet;
        }

        for (byte[] bytes : requestMap.values()) {
            ConsumerPartitionAssignor.Assignment assignment = ConsumerProtocol.deserializeAssignment(ByteBuffer.wrap(bytes));
            resultSet.addAll(assignment.partitions());
        }

        return resultSet;
    }

    public static Map<String, byte[]> test(Set<String> members) {
        Map<String, List<TopicPartition>> assignments = new HashMap<>();
        for (String member : members) {
            List<TopicPartition> list = new ArrayList<>();
            TopicPartition tp = new TopicPartition("topic6", 0);
            TopicPartition tp2 = new TopicPartition("kafka2.topic6", 0);
            list.add(tp);
            list.add(tp2);
            assignments.put(member, list);
        }

        // key memeberId, val
        Map<String, ConsumerPartitionAssignor.Assignment> assignmentMap = new HashMap<>();
        for (Map.Entry<String, List<TopicPartition>> assignmentEntry : assignments.entrySet()) {
            assignmentMap.put(assignmentEntry.getKey(), new ConsumerPartitionAssignor.Assignment(assignmentEntry.getValue()));
        }


        Map<String, ByteBuffer> groupAssignment = new HashMap<>();
        for (Map.Entry<String, ConsumerPartitionAssignor.Assignment> assignmentEntry : assignmentMap.entrySet()) {
            ByteBuffer buffer = ConsumerProtocol.serializeAssignment(assignmentEntry.getValue());
            groupAssignment.put(assignmentEntry.getKey(), buffer);
        }

        List<SyncGroupRequestData.SyncGroupRequestAssignment> groupAssignmentList = new ArrayList<>();
        for (Map.Entry<String, ByteBuffer> assignment : groupAssignment.entrySet()) {
            groupAssignmentList.add(new SyncGroupRequestData.SyncGroupRequestAssignment()
                    .setMemberId(assignment.getKey())
                    .setAssignment(Utils.toArray(assignment.getValue()))
            );
        }

        Map<String, byte[]> resultMap = new HashMap<>();
        for (SyncGroupRequestData.SyncGroupRequestAssignment assignment : groupAssignmentList) {
            resultMap.put(assignment.memberId(), assignment.assignment());
        }

        return resultMap;
    }
}
