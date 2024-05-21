package kafka.rebalance;

import org.apache.kafka.common.TopicPartition;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class FederationRebalanceHandler {

    public static AssignResult calculatePartitionAssign(Map<String, Set<String>> localMap,
                                                        Map<String, Set<String>> remoteMap,
                                                        Map<String, Integer> topicAndPartitionNumMap,
                                                        String localAlias,
                                                        String remoteAlias) {
        Set<String> allTopics = findAllTopics(localMap, remoteMap, localAlias, remoteAlias);

        Map<String, Set<TopicPartition>> localMemberAndPartitionMap = new HashMap<>();
        Map<String, Set<TopicPartition>> remoteMemberAndPartitionMap = new HashMap<>();
        for (String memberId : localMap.keySet()) {
            localMemberAndPartitionMap.put(memberId, new HashSet<>());
        }
        for (String memberId : remoteMap.keySet()) {
            remoteMemberAndPartitionMap.put(memberId, new HashSet<>());
        }

        for (String topic : allTopics) {
            int partitionNum = topicAndPartitionNumMap.get(topic);
            doAssign(localMemberAndPartitionMap, remoteMemberAndPartitionMap, localAlias, remoteAlias, topic, partitionNum);
        }

        return new AssignResult(localMemberAndPartitionMap, remoteMemberAndPartitionMap);
    }

    private static void doAssign(Map<String, Set<TopicPartition>> localMemberAndPartitionMap,
                                 Map<String, Set<TopicPartition>> remoteMemberAndPartitionMap,
                                 String localAlias,
                                 String remoteAlias,
                                 String topic,
                                 int partitionNum) {

        int totalPartitionNum = partitionNum * 2;
        int totalConsumerNum = localMemberAndPartitionMap.size() + remoteMemberAndPartitionMap.size();
        int perMemberNumber = totalPartitionNum / totalConsumerNum;
        int remaining = totalPartitionNum % totalConsumerNum;

        List<String> shuffleLocalList = new ArrayList<>(localMemberAndPartitionMap.keySet());
        Collections.shuffle(shuffleLocalList);
        Iterator<String> localIterator = shuffleLocalList.iterator();
        List<String> shuffleRemoteList = new ArrayList<>(remoteMemberAndPartitionMap.keySet());
        Collections.shuffle(shuffleRemoteList);
        Iterator<String> remoteIterator = shuffleRemoteList.iterator();


        int localPartitionIndex = 0;
        int remotePartitionIndex = 0;

        while (true) {
            if (localIterator.hasNext()) {
                String memberId = localIterator.next();
                Set<TopicPartition> topicPartitions = localMemberAndPartitionMap.get(memberId);
                for (int i = 0; i < perMemberNumber; i++) {
                    if (localPartitionIndex < partitionNum) {
                        topicPartitions.add(new TopicPartition(topic, localPartitionIndex));
                        localPartitionIndex++;
                    } else {
                        topicPartitions.add(new TopicPartition(remoteAlias + "." + topic, remotePartitionIndex));
                        remotePartitionIndex++;
                    }
                }
            }
            if (remoteIterator.hasNext()) {
                String memberId = remoteIterator.next();
                Set<TopicPartition> topicPartitions = remoteMemberAndPartitionMap.get(memberId);
                for (int i = 0; i < perMemberNumber; i++) {
                    if (remotePartitionIndex < partitionNum) {
                        topicPartitions.add(new TopicPartition(topic, remotePartitionIndex));
                        remotePartitionIndex++;
                    } else {
                        topicPartitions.add(new TopicPartition(localAlias + "." + topic, localPartitionIndex));
                        localPartitionIndex++;
                    }
                }
            }
            if (!localIterator.hasNext() && !remoteIterator.hasNext()) {
                break;
            }
            if (localPartitionIndex >= partitionNum && remotePartitionIndex >= partitionNum) {
                break;
            }
        }

        if (remaining > 0) {
            localIterator = shuffleLocalList.iterator();
            remoteIterator = shuffleRemoteList.iterator();
            while (true) {
                if (localIterator.hasNext()) {
                    String memberId = localIterator.next();
                    Set<TopicPartition> topicPartitions = localMemberAndPartitionMap.get(memberId);
                    if (localPartitionIndex < partitionNum) {
                        topicPartitions.add(new TopicPartition(topic, localPartitionIndex));
                        localPartitionIndex++;
                    } else {
                        topicPartitions.add(new TopicPartition(remoteAlias + "." + topic, remotePartitionIndex));
                        remotePartitionIndex++;
                    }
                }
                if (remoteIterator.hasNext()) {
                    String memberId = remoteIterator.next();
                    Set<TopicPartition> topicPartitions = remoteMemberAndPartitionMap.get(memberId);
                    if (remotePartitionIndex < partitionNum) {
                        topicPartitions.add(new TopicPartition(topic, remotePartitionIndex));
                        remotePartitionIndex++;
                    } else {
                        topicPartitions.add(new TopicPartition(localAlias + "." + topic, localPartitionIndex));
                        localPartitionIndex++;
                    }
                }
                if (localPartitionIndex >= partitionNum && remotePartitionIndex >= partitionNum) {
                    break;
                }
            }
        }
    }

    private static Set<String> findAllTopics(Map<String, Set<String>> localMap,
                                             Map<String, Set<String>> remoteMap,
                                             String localAlias,
                                             String remoteAlias) {

        Set<String> resultSet = new HashSet<>();
        for (Set<String> localTopics : localMap.values()) {
            for (String localTopic : localTopics) {
                if (localTopic.startsWith(remoteAlias)) {
                    continue;
                }
                resultSet.add(localTopic);
            }
        }

        for (Set<String> remoteTopics : remoteMap.values()) {
            for (String remoteTopic : remoteTopics) {
                if (remoteTopic.startsWith(localAlias)) {
                    continue;
                }
                resultSet.add(remoteTopic);
            }
        }
        return resultSet;
    }

    public static class AssignResult {
        private Map<String, Set<TopicPartition>> localMemberAndPartitionMap;
        private Map<String, Set<TopicPartition>> remoteMemberAndPartitionMap;

        public AssignResult(Map<String, Set<TopicPartition>> localMemberAndPartitionMap,
                            Map<String, Set<TopicPartition>> remoteMemberAndPartitionMap) {
            this.localMemberAndPartitionMap = localMemberAndPartitionMap;
            this.remoteMemberAndPartitionMap = remoteMemberAndPartitionMap;
        }

        public Map<String, Set<TopicPartition>> getLocalMemberAndPartitionMap() {
            return localMemberAndPartitionMap;
        }

        public Map<String, Set<TopicPartition>> getRemoteMemberAndPartitionMap() {
            return remoteMemberAndPartitionMap;
        }
    }

}
