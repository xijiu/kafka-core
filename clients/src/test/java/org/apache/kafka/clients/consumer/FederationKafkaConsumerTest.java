/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.kafka.clients.consumer;

import org.apache.kafka.clients.ApiVersions;
import org.apache.kafka.clients.ClientRequest;
import org.apache.kafka.clients.GroupRebalanceConfig;
import org.apache.kafka.clients.KafkaClient;
import org.apache.kafka.clients.MockClient;
import org.apache.kafka.clients.NodeApiVersions;
import org.apache.kafka.clients.consumer.internals.ConsumerCoordinator;
import org.apache.kafka.clients.consumer.internals.ConsumerInterceptors;
import org.apache.kafka.clients.consumer.internals.ConsumerMetadata;
import org.apache.kafka.clients.consumer.internals.ConsumerMetrics;
import org.apache.kafka.clients.consumer.internals.ConsumerNetworkClient;
import org.apache.kafka.clients.consumer.internals.ConsumerProtocol;
import org.apache.kafka.clients.consumer.internals.Fetcher;
import org.apache.kafka.clients.consumer.internals.MockRebalanceListener;
import org.apache.kafka.clients.consumer.internals.SubscriptionState;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.ClusterChangeHandler;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.InvalidConfigurationException;
import org.apache.kafka.common.errors.InvalidGroupIdException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.internals.ClusterResourceListeners;
import org.apache.kafka.common.message.HeartbeatResponseData;
import org.apache.kafka.common.message.JoinGroupRequestData;
import org.apache.kafka.common.message.JoinGroupResponseData;
import org.apache.kafka.common.message.LeaveGroupResponseData;
import org.apache.kafka.common.message.ListOffsetsRequestData.ListOffsetsPartition;
import org.apache.kafka.common.message.ListOffsetsResponseData;
import org.apache.kafka.common.message.ListOffsetsResponseData.ListOffsetsPartitionResponse;
import org.apache.kafka.common.message.ListOffsetsResponseData.ListOffsetsTopicResponse;
import org.apache.kafka.common.message.MetadataResponseData;
import org.apache.kafka.common.message.SyncGroupResponseData;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.metrics.Sensor;
import org.apache.kafka.common.metrics.stats.Avg;
import org.apache.kafka.common.network.Selectable;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.protocol.types.RawTaggedField;
import org.apache.kafka.common.record.CompressionType;
import org.apache.kafka.common.record.MemoryRecords;
import org.apache.kafka.common.record.MemoryRecordsBuilder;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.requests.AbstractRequest;
import org.apache.kafka.common.requests.AbstractResponse;
import org.apache.kafka.common.requests.FetchRequest;
import org.apache.kafka.common.requests.FetchResponse;
import org.apache.kafka.common.requests.FindCoordinatorResponse;
import org.apache.kafka.common.requests.HeartbeatResponse;
import org.apache.kafka.common.requests.JoinGroupRequest;
import org.apache.kafka.common.requests.JoinGroupResponse;
import org.apache.kafka.common.requests.LeaveGroupResponse;
import org.apache.kafka.common.requests.ListOffsetsRequest;
import org.apache.kafka.common.requests.ListOffsetsResponse;
import org.apache.kafka.common.requests.MetadataResponse;
import org.apache.kafka.common.requests.OffsetCommitRequest;
import org.apache.kafka.common.requests.OffsetCommitResponse;
import org.apache.kafka.common.requests.OffsetFetchResponse;
import org.apache.kafka.common.requests.RequestTestUtils;
import org.apache.kafka.common.requests.SyncGroupResponse;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.utils.LogContext;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.test.MockConsumerInterceptor;
import org.apache.kafka.test.MockMetricsReporter;
import org.apache.kafka.test.TestUtils;
import org.junit.jupiter.api.Test;

import javax.management.MBeanServer;
import javax.management.ObjectName;
import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.ConcurrentModificationException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static java.util.Arrays.asList;
import static java.util.Collections.emptyMap;
import static java.util.Collections.singleton;
import static java.util.Collections.singletonList;
import static java.util.Collections.singletonMap;
import static org.apache.kafka.common.requests.FetchMetadata.INVALID_SESSION_ID;
import static org.apache.kafka.common.utils.Utils.mkEntry;
import static org.apache.kafka.common.utils.Utils.mkMap;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

public class FederationKafkaConsumerTest {
    private final String topic = "test";
    private final TopicPartition tp0 = new TopicPartition(topic, 0);
    private final TopicPartition tp1 = new TopicPartition(topic, 1);

    private final String topic2 = "test2";
    private final TopicPartition t2p0 = new TopicPartition(topic2, 0);

    private final String topic3 = "test3";
    private final TopicPartition t3p0 = new TopicPartition(topic3, 0);

    private final int sessionTimeoutMs = 10000;
    private final int heartbeatIntervalMs = 1000;

    // Set auto commit interval lower than heartbeat so we don't need to deal with
    // a concurrent heartbeat request
    private final int autoCommitIntervalMs = 500;

    private final String groupId = "mock-group";
    private final String memberId = "memberId";
    private final String leaderId = "leaderId";
    private final Optional<String> groupInstanceId = Optional.of("mock-instance");

    private final String partitionRevoked = "Hit partition revoke ";
    private final String partitionAssigned = "Hit partition assign ";
    private final String partitionLost = "Hit partition lost ";

    private final Collection<TopicPartition> singleTopicPartition = Collections.singleton(new TopicPartition(topic, 0));

    private final String prefix_1 = "__cluster1";
    private final String prefix_2 = "__cluster2";

    private MetadataResponse mokcMetadataResponse(int seq) {
        MetadataResponseData data = new MetadataResponseData();
        List<RawTaggedField> list = data.unknownTaggedFields();
        if (seq == 1) {
            list.add(new RawTaggedField(1, prefix_1.getBytes(StandardCharsets.UTF_8)));
            list.add(new RawTaggedField(2, prefix_2.getBytes(StandardCharsets.UTF_8)));
        } else {
            list.add(new RawTaggedField(1, prefix_2.getBytes(StandardCharsets.UTF_8)));
            list.add(new RawTaggedField(2, prefix_1.getBytes(StandardCharsets.UTF_8)));
        }
        ByteBuffer byteBuffer = ByteBuffer.allocate(4);
        byteBuffer.putInt(seq);
        list.add(new RawTaggedField(3, byteBuffer.array()));
        return new MetadataResponse(data, (short) 9);
    }

    @Test
    public void subscribeTest() {
        Time time = new MockTime();
        SubscriptionState subscription = new SubscriptionState(new LogContext(), OffsetResetStrategy.NONE);
        ConsumerMetadata metadata = createMetadata(subscription);
        MockClient client = new MockClient(time, metadata);
        initMetadata(client, Collections.singletonMap(topic, 1));

        ClusterChangeHandler clusterChangeHandler = new ClusterChangeHandler(null, null, new LogContext());
        clusterChangeHandler.resetFederationAlias(mokcMetadataResponse(1));

        KafkaConsumer<String, String> consumer = newConsumer(time, client, subscription, metadata, new RoundRobinAssignor(),
                true, groupId, groupInstanceId, false, clusterChangeHandler);

        List<String> topicList = singletonList("topic1");
        consumer.subscribe(topicList);
        Set<String> topicSet = consumer.subscription();
        List<String> subscribeTopicList = toList(topicSet);
        System.out.println(subscribeTopicList);
        assertEquals(1, subscribeTopicList.size());
        assertEquals("topic1", subscribeTopicList.get(0));

        Set<String> subscriptionSet = subscription.subscription();
        System.out.println(subscriptionSet);
        assertEquals(2, subscriptionSet.size());
        assertTrue(subscriptionSet.contains("topic1"));
        assertTrue(subscriptionSet.contains(prefix_2 + ".topic1"));
        consumer.close();
    }

    private <T> List<T> toList(Set<T> set) {
        return new ArrayList<>(set);
    }

    private <T> Set<T> toSet(List<T> list) {
        return new HashSet<>(list);
    }

    @Test
    public void unSubscribeTest() {
        Time time = new MockTime();
        SubscriptionState subscription = new SubscriptionState(new LogContext(), OffsetResetStrategy.NONE);
        ConsumerMetadata metadata = createMetadata(subscription);
        MockClient client = new MockClient(time, metadata);
        initMetadata(client, Collections.singletonMap(topic, 1));

        ClusterChangeHandler clusterChangeHandler = new ClusterChangeHandler(null, null, new LogContext());
        clusterChangeHandler.resetFederationAlias(mokcMetadataResponse(1));

        KafkaConsumer<String, String> consumer = newConsumer(time, client, subscription, metadata, new RoundRobinAssignor(),
                true, groupId, groupInstanceId, false, clusterChangeHandler);

        List<String> topicList = singletonList("topic1");
        consumer.subscribe(topicList);
        consumer.unsubscribe();


        Set<String> topicSet = consumer.subscription();
        System.out.println("unSubscribe topic : " + topicSet);
        assertEquals(0, topicSet.size());

        Set<String> subscriptionSet = subscription.subscription();
        System.out.println("unSubscribe topic : " + subscriptionSet);
        assertEquals(0, subscriptionSet.size());
        consumer.close();
    }

    @Test
    public void assignTest1() {
        Time time = new MockTime();
        SubscriptionState subscription = new SubscriptionState(new LogContext(), OffsetResetStrategy.NONE);
        ConsumerMetadata metadata = createMetadata(subscription);
        MockClient client = new MockClient(time, metadata);
        initMetadata(client, Collections.singletonMap(topic, 1));

        ClusterChangeHandler clusterChangeHandler = new ClusterChangeHandler(null, null, new LogContext());
        clusterChangeHandler.resetFederationAlias(mokcMetadataResponse(1));

        KafkaConsumer<String, String> consumer = newConsumer(time, client, subscription, metadata, new RoundRobinAssignor(),
                true, groupId, groupInstanceId, false, clusterChangeHandler);

        List<TopicPartition> topicPartitionList = new ArrayList<>();
        topicPartitionList.add(new TopicPartition("topic1", 0));
        consumer.assign(topicPartitionList);

        System.out.println(consumer.assignment());
        List<TopicPartition> topicAssignmentPartitions = toList(consumer.assignment());
        assertEquals(1, topicAssignmentPartitions.size());
        assertEquals(new TopicPartition("topic1", 0), topicAssignmentPartitions.get(0));

        System.out.println(subscription.assignedPartitions());
        Set<TopicPartition> realAssignPartitions = subscription.assignedPartitions();
        assertEquals(1, realAssignPartitions.size());
        assertTrue(realAssignPartitions.contains(new TopicPartition("topic1", 0)));
        consumer.close();
    }

    @Test
    public void assignTest2() {
        Time time = new MockTime();
        SubscriptionState subscription = new SubscriptionState(new LogContext(), OffsetResetStrategy.NONE);
        ConsumerMetadata metadata = createMetadata(subscription);
        MockClient client = new MockClient(time, metadata);
        initMetadata(client, Collections.singletonMap(topic, 1));

        ClusterChangeHandler clusterChangeHandler = new ClusterChangeHandler(null, null, new LogContext());
        clusterChangeHandler.resetFederationAlias(mokcMetadataResponse(1));

        KafkaConsumer<String, String> consumer = newConsumer(time, client, subscription, metadata, new RoundRobinAssignor(),
                true, groupId, groupInstanceId, false, clusterChangeHandler);

        List<TopicPartition> topicPartitionList = new ArrayList<>();
        topicPartitionList.add(new TopicPartition("topic1", 1));
        consumer.assign(topicPartitionList);

        System.out.println(consumer.assignment());
        List<TopicPartition> topicAssignmentPartitions = toList(consumer.assignment());
        assertEquals(1, topicAssignmentPartitions.size());
        assertEquals(new TopicPartition("topic1", 1), topicAssignmentPartitions.get(0));

        System.out.println(subscription.assignedPartitions());
        Set<TopicPartition> realAssignPartitions = subscription.assignedPartitions();
        assertEquals(1, realAssignPartitions.size());
        assertTrue(realAssignPartitions.contains(new TopicPartition(prefix_2 + ".topic1", 0)));
        consumer.close();
    }

    @Test
    public void assignTest3() {
        Time time = new MockTime();
        SubscriptionState subscription = new SubscriptionState(new LogContext(), OffsetResetStrategy.NONE);
        ConsumerMetadata metadata = createMetadata(subscription);
        MockClient client = new MockClient(time, metadata);
        initMetadata(client, Collections.singletonMap(topic, 1));

        ClusterChangeHandler clusterChangeHandler = new ClusterChangeHandler(null, null, new LogContext());
        clusterChangeHandler.resetFederationAlias(mokcMetadataResponse(2));

        KafkaConsumer<String, String> consumer = newConsumer(time, client, subscription, metadata, new RoundRobinAssignor(),
                true, groupId, groupInstanceId, false, clusterChangeHandler);

        List<TopicPartition> topicPartitionList = new ArrayList<>();
        topicPartitionList.add(new TopicPartition("topic1", 1));
        consumer.assign(topicPartitionList);

        System.out.println(consumer.assignment());
        List<TopicPartition> topicAssignmentPartitions = toList(consumer.assignment());
        assertEquals(1, topicAssignmentPartitions.size());
        assertEquals(new TopicPartition("topic1", 1), topicAssignmentPartitions.get(0));

        System.out.println(subscription.assignedPartitions());
        Set<TopicPartition> realAssignPartitions = subscription.assignedPartitions();
        assertEquals(1, realAssignPartitions.size());
        assertTrue(realAssignPartitions.contains(new TopicPartition("topic1", 0)));
        consumer.close();
    }

    @Test
    public void assignTest4() {
        Time time = new MockTime();
        SubscriptionState subscription = new SubscriptionState(new LogContext(), OffsetResetStrategy.NONE);
        ConsumerMetadata metadata = createMetadata(subscription);
        MockClient client = new MockClient(time, metadata);
        initMetadata(client, Collections.singletonMap(topic, 1));

        ClusterChangeHandler clusterChangeHandler = new ClusterChangeHandler(null, null, new LogContext());
        clusterChangeHandler.resetFederationAlias(mokcMetadataResponse(1));

        KafkaConsumer<String, String> consumer = newConsumer(time, client, subscription, metadata, new RoundRobinAssignor(),
                true, groupId, groupInstanceId, false, clusterChangeHandler);

        List<TopicPartition> topicPartitionList = new ArrayList<>();
        topicPartitionList.add(new TopicPartition("topic1", 0));
        topicPartitionList.add(new TopicPartition("topic1", 1));
        topicPartitionList.add(new TopicPartition("topic1", 2));
        topicPartitionList.add(new TopicPartition("topic1", 3));
        consumer.assign(topicPartitionList);

        System.out.println(consumer.assignment());
        Set<TopicPartition> topicAssignmentPartitions = consumer.assignment();
        assertEquals(4, topicAssignmentPartitions.size());
        assertTrue(topicAssignmentPartitions.contains(new TopicPartition("topic1", 0)));
        assertTrue(topicAssignmentPartitions.contains(new TopicPartition("topic1", 1)));
        assertTrue(topicAssignmentPartitions.contains(new TopicPartition("topic1", 2)));
        assertTrue(topicAssignmentPartitions.contains(new TopicPartition("topic1", 3)));

        System.out.println(subscription.assignedPartitions());
        Set<TopicPartition> realAssignPartitions = subscription.assignedPartitions();
        assertEquals(4, realAssignPartitions.size());
        assertTrue(realAssignPartitions.contains(new TopicPartition("topic1", 0)));
        assertTrue(realAssignPartitions.contains(new TopicPartition(prefix_2 + ".topic1", 0)));
        assertTrue(realAssignPartitions.contains(new TopicPartition("topic1", 1)));
        assertTrue(realAssignPartitions.contains(new TopicPartition(prefix_2 + ".topic1", 1)));

        consumer.close();
    }

    @Test
    public void assignTest5() {
        Time time = new MockTime();
        SubscriptionState subscription = new SubscriptionState(new LogContext(), OffsetResetStrategy.NONE);
        ConsumerMetadata metadata = createMetadata(subscription);
        MockClient client = new MockClient(time, metadata);
        initMetadata(client, Collections.singletonMap(topic, 1));

        ClusterChangeHandler clusterChangeHandler = new ClusterChangeHandler(null, null, new LogContext());
        clusterChangeHandler.resetFederationAlias(mokcMetadataResponse(2));

        KafkaConsumer<String, String> consumer = newConsumer(time, client, subscription, metadata, new RoundRobinAssignor(),
                true, groupId, groupInstanceId, false, clusterChangeHandler);

        List<TopicPartition> topicPartitionList = new ArrayList<>();
        topicPartitionList.add(new TopicPartition("topic1", 0));
        topicPartitionList.add(new TopicPartition("topic1", 1));
        topicPartitionList.add(new TopicPartition("topic1", 2));
        topicPartitionList.add(new TopicPartition("topic1", 3));
        consumer.assign(topicPartitionList);

        System.out.println(consumer.assignment());
        Set<TopicPartition> topicAssignmentPartitions = consumer.assignment();
        assertEquals(4, topicAssignmentPartitions.size());
        assertTrue(topicAssignmentPartitions.contains(new TopicPartition("topic1", 0)));
        assertTrue(topicAssignmentPartitions.contains(new TopicPartition("topic1", 1)));
        assertTrue(topicAssignmentPartitions.contains(new TopicPartition("topic1", 2)));
        assertTrue(topicAssignmentPartitions.contains(new TopicPartition("topic1", 3)));

        System.out.println(subscription.assignedPartitions());
        Set<TopicPartition> realAssignPartitions = subscription.assignedPartitions();
        assertEquals(4, realAssignPartitions.size());
        assertTrue(realAssignPartitions.contains(new TopicPartition("topic1", 0)));
        assertTrue(realAssignPartitions.contains(new TopicPartition(prefix_1 + ".topic1", 0)));
        assertTrue(realAssignPartitions.contains(new TopicPartition("topic1", 1)));
        assertTrue(realAssignPartitions.contains(new TopicPartition(prefix_1 + ".topic1", 1)));

        consumer.close();
    }

    @Test
    public void unAssignTest() {
        Time time = new MockTime();
        SubscriptionState subscription = new SubscriptionState(new LogContext(), OffsetResetStrategy.NONE);
        ConsumerMetadata metadata = createMetadata(subscription);
        MockClient client = new MockClient(time, metadata);
        initMetadata(client, Collections.singletonMap(topic, 1));

        ClusterChangeHandler clusterChangeHandler = new ClusterChangeHandler(null, null, new LogContext());
        clusterChangeHandler.resetFederationAlias(mokcMetadataResponse(2));

        KafkaConsumer<String, String> consumer = newConsumer(time, client, subscription, metadata, new RoundRobinAssignor(),
                true, groupId, groupInstanceId, false, clusterChangeHandler);

        List<TopicPartition> topicPartitionList = new ArrayList<>();
        topicPartitionList.add(new TopicPartition("topic1", 0));
        topicPartitionList.add(new TopicPartition("topic1", 1));
        topicPartitionList.add(new TopicPartition("topic1", 2));
        topicPartitionList.add(new TopicPartition("topic1", 3));
        consumer.assign(topicPartitionList);
        consumer.unsubscribe();

        System.out.println(consumer.assignment());
        Set<TopicPartition> topicAssignmentPartitions = consumer.assignment();
        assertEquals(0, topicAssignmentPartitions.size());

        System.out.println(subscription.assignedPartitions());
        Set<TopicPartition> realAssignPartitions = subscription.assignedPartitions();
        assertEquals(0, realAssignPartitions.size());

        consumer.close();
    }

    private KafkaConsumer<byte[], byte[]> newConsumer(String groupId, Optional<Boolean> enableAutoCommit) {
        Properties props = new Properties();
        props.setProperty(ConsumerConfig.CLIENT_ID_CONFIG, "my.consumer");
        props.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9999");
        props.setProperty(ConsumerConfig.METRIC_REPORTER_CLASSES_CONFIG, MockMetricsReporter.class.getName());
        if (groupId != null)
            props.setProperty(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        enableAutoCommit.ifPresent(
            autoCommit -> props.setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, autoCommit.toString()));
        return newConsumer(props);
    }

    private KafkaConsumer<byte[], byte[]> newConsumer(Properties props) {
        return new KafkaConsumer<>(props, new ByteArrayDeserializer(), new ByteArrayDeserializer());
    }


    private void initMetadata(MockClient mockClient, Map<String, Integer> partitionCounts) {
        MetadataResponse initialMetadata = RequestTestUtils.metadataUpdateWith(1, partitionCounts);

        mockClient.updateMetadata(initialMetadata);
    }

    private ConsumerRebalanceListener getConsumerRebalanceListener(final KafkaConsumer<String, String> consumer) {
        return new ConsumerRebalanceListener() {
            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
            }

            @Override
            public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                // set initial position so we don't need a lookup
                for (TopicPartition partition : partitions)
                    consumer.seek(partition, 0);
            }
        };
    }

    private ConsumerMetadata createMetadata(SubscriptionState subscription) {
        return new ConsumerMetadata(0, Long.MAX_VALUE, false, false,
                                    subscription, new LogContext(), new ClusterResourceListeners());
    }

    private Node prepareRebalance(MockClient client, Node node, ConsumerPartitionAssignor assignor, List<TopicPartition> partitions, Node coordinator) {
        if (coordinator == null) {
            // lookup coordinator
            client.prepareResponseFrom(FindCoordinatorResponse.prepareResponse(Errors.NONE, node), node);
            coordinator = new Node(Integer.MAX_VALUE - node.id(), node.host(), node.port());
        }

        // join group
        client.prepareResponseFrom(joinGroupFollowerResponse(assignor, 1, memberId, leaderId, Errors.NONE), coordinator);

        // sync group
        client.prepareResponseFrom(syncGroupResponse(partitions, Errors.NONE), coordinator);

        return coordinator;
    }

    private OffsetCommitResponse offsetCommitResponse(Map<TopicPartition, Errors> responseData) {
        return new OffsetCommitResponse(responseData);
    }

    private JoinGroupResponse joinGroupFollowerResponse(ConsumerPartitionAssignor assignor, int generationId, String memberId, String leaderId, Errors error) {
        return new JoinGroupResponse(
                new JoinGroupResponseData()
                        .setErrorCode(error.code())
                        .setGenerationId(generationId)
                        .setProtocolName(assignor.name())
                        .setLeader(leaderId)
                        .setMemberId(memberId)
                        .setMembers(Collections.emptyList())
        );
    }

    private SyncGroupResponse syncGroupResponse(List<TopicPartition> partitions, Errors error) {
        ByteBuffer buf = ConsumerProtocol.serializeAssignment(new ConsumerPartitionAssignor.Assignment(partitions));
        return new SyncGroupResponse(
                new SyncGroupResponseData()
                        .setErrorCode(error.code())
                        .setAssignment(Utils.toArray(buf))
        );
    }

    private OffsetFetchResponse offsetResponse(Map<TopicPartition, Long> offsets, Errors error) {
        Map<TopicPartition, OffsetFetchResponse.PartitionData> partitionData = new HashMap<>();
        for (Map.Entry<TopicPartition, Long> entry : offsets.entrySet()) {
            partitionData.put(entry.getKey(), new OffsetFetchResponse.PartitionData(entry.getValue(),
                    Optional.empty(), "", error));
        }
        return new OffsetFetchResponse(Errors.NONE, partitionData);
    }

    private FetchResponse<MemoryRecords> fetchResponse(Map<TopicPartition, FetchInfo> fetches) {
        LinkedHashMap<TopicPartition, FetchResponse.PartitionData<MemoryRecords>> tpResponses = new LinkedHashMap<>();
        for (Map.Entry<TopicPartition, FetchInfo> fetchEntry : fetches.entrySet()) {
            TopicPartition partition = fetchEntry.getKey();
            long fetchOffset = fetchEntry.getValue().offset;
            int fetchCount = fetchEntry.getValue().count;
            final MemoryRecords records;
            if (fetchCount == 0) {
                records = MemoryRecords.EMPTY;
            } else {
                MemoryRecordsBuilder builder = MemoryRecords.builder(ByteBuffer.allocate(1024), CompressionType.NONE,
                        TimestampType.CREATE_TIME, fetchOffset);
                for (int i = 0; i < fetchCount; i++)
                    builder.append(0L, ("key-" + i).getBytes(), ("value-" + i).getBytes());
                records = builder.build();
            }
            tpResponses.put(partition, new FetchResponse.PartitionData<>(
                    Errors.NONE, 0, FetchResponse.INVALID_LAST_STABLE_OFFSET,
                    0L, null, records));
        }
        return new FetchResponse<>(Errors.NONE, tpResponses, 0, INVALID_SESSION_ID);
    }

    private FetchResponse<MemoryRecords> fetchResponse(TopicPartition partition, long fetchOffset, int count) {
        FetchInfo fetchInfo = new FetchInfo(fetchOffset, count);
        return fetchResponse(Collections.singletonMap(partition, fetchInfo));
    }

    private KafkaConsumer<String, String> newConsumer(Time time,
                                                      KafkaClient client,
                                                      SubscriptionState subscription,
                                                      ConsumerMetadata metadata,
                                                      ConsumerPartitionAssignor assignor,
                                                      boolean autoCommitEnabled,
                                                      Optional<String> groupInstanceId) {
        return newConsumer(time, client, subscription, metadata, assignor, autoCommitEnabled, groupId, groupInstanceId, false, null);
    }

    private KafkaConsumer<String, String> newConsumerNoAutoCommit(Time time,
                                                                  KafkaClient client,
                                                                  SubscriptionState subscription,
                                                                  ConsumerMetadata metadata) {
        return newConsumer(time, client, subscription, metadata, new RangeAssignor(), false, groupId, groupInstanceId, false, null);
    }

    private KafkaConsumer<String, String> newConsumer(Time time,
                                                      KafkaClient client,
                                                      SubscriptionState subscription,
                                                      ConsumerMetadata metadata,
                                                      ConsumerPartitionAssignor assignor,
                                                      boolean autoCommitEnabled,
                                                      String groupId,
                                                      Optional<String> groupInstanceId,
                                                      boolean throwOnStableOffsetNotSupported,
                                                      ClusterChangeHandler clusterChangeHandler) {
        String clientId = "mock-consumer";
        String metricGroupPrefix = "consumer";
        long retryBackoffMs = 100;
        int requestTimeoutMs = 30000;
        int defaultApiTimeoutMs = 30000;
        int minBytes = 1;
        int maxBytes = Integer.MAX_VALUE;
        int maxWaitMs = 500;
        int fetchSize = 1024 * 1024;
        int maxPollRecords = Integer.MAX_VALUE;
        boolean checkCrcs = true;
        int rebalanceTimeoutMs = 60000;

        Deserializer<String> keyDeserializer = new StringDeserializer();
        Deserializer<String> valueDeserializer = new StringDeserializer();

        List<ConsumerPartitionAssignor> assignors = singletonList(assignor);
        ConsumerInterceptors<String, String> interceptors = new ConsumerInterceptors<>(Collections.emptyList());

        Metrics metrics = new Metrics(time);
        ConsumerMetrics metricsRegistry = new ConsumerMetrics(metricGroupPrefix);

        LogContext loggerFactory = new LogContext();
        ConsumerNetworkClient consumerClient = new ConsumerNetworkClient(loggerFactory, client, metadata, time,
                retryBackoffMs, requestTimeoutMs, heartbeatIntervalMs);

        GroupRebalanceConfig rebalanceConfig = new GroupRebalanceConfig(sessionTimeoutMs,
                                                                        rebalanceTimeoutMs,
                                                                        heartbeatIntervalMs,
                                                                        groupId,
                                                                        groupInstanceId,
                                                                        retryBackoffMs,
                                                                        true);
        ConsumerCoordinator consumerCoordinator = new ConsumerCoordinator(rebalanceConfig,
                                                                          loggerFactory,
                                                                          consumerClient,
                                                                          assignors,
                                                                          metadata,
                                                                          subscription,
                                                                          metrics,
                                                                          metricGroupPrefix,
                                                                          time,
                                                                          autoCommitEnabled,
                                                                          autoCommitIntervalMs,
                                                                          interceptors,
                                                                          throwOnStableOffsetNotSupported,null);
        Fetcher<String, String> fetcher = new Fetcher<>(
                loggerFactory,
                consumerClient,
                minBytes,
                maxBytes,
                maxWaitMs,
                fetchSize,
                maxPollRecords,
                checkCrcs,
                "",
                keyDeserializer,
                valueDeserializer,
                metadata,
                subscription,
                metrics,
                metricsRegistry.fetcherMetrics,
                time,
                retryBackoffMs,
                requestTimeoutMs,
                IsolationLevel.READ_UNCOMMITTED,
                new ApiVersions(),
                null);

        return new KafkaConsumer<>(
                loggerFactory,
                clientId,
                consumerCoordinator,
                keyDeserializer,
                valueDeserializer,
                fetcher,
                interceptors,
                time,
                consumerClient,
                metrics,
                subscription,
                metadata,
                retryBackoffMs,
                requestTimeoutMs,
                defaultApiTimeoutMs,
                assignors,
                groupId,
                clusterChangeHandler);
    }

    private static class FetchInfo {
        long offset;
        int count;

        FetchInfo(long offset, int count) {
            this.offset = offset;
            this.count = count;
        }
    }
}
