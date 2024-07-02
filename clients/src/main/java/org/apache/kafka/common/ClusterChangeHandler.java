package org.apache.kafka.common;

import org.apache.kafka.clients.ClientResponse;
import org.apache.kafka.clients.ClientUtils;
import org.apache.kafka.clients.Metadata;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.internals.ConsumerNetworkClient;
import org.apache.kafka.clients.consumer.internals.RequestFuture;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.internals.Topic;
import org.apache.kafka.common.protocol.types.RawTaggedField;
import org.apache.kafka.common.requests.MetadataRequest;
import org.apache.kafka.common.requests.MetadataResponse;
import org.apache.kafka.common.utils.LogContext;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.Timer;
import org.slf4j.Logger;

import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentSkipListSet;

/**
 * 重置元数据处理器
 */
public class ClusterChangeHandler {
    private final Logger log;
    private long allNodesDisconnectStartTime = -1L;
    private final Set<String> disconnectNodes = new ConcurrentSkipListSet<>();
    private final Metadata metadata;
    /** 元数据正在重置中 */
    private volatile boolean onMetadataReset = false;
    private final AbstractConfig config;
    private final boolean enable;
    private volatile String federationLocalClusterAlias;
    private volatile String federationRemoteClusterAlias;
    private volatile int federationSeq = -1;
    private volatile long epoch = 0;
    private ConsumerNetworkClient consumerNetworkClient = null;
    private final Time time = Time.SYSTEM;
    private long lastPrintLogTimestamp = -1L;
    private static final Set<String> innerTopics = Collections.unmodifiableSet(
            new HashSet<>(Arrays.asList(Topic.GROUP_METADATA_TOPIC_NAME, Topic.TRANSACTION_STATE_TOPIC_NAME)));

    private static boolean isMM2 = false;


    public ClusterChangeHandler(Metadata metadata, AbstractConfig config, LogContext logContext) {
        this.metadata = metadata;
        this.config = config;
        this.enable = true;
        log = logContext.logger(ClusterChangeHandler.class);
    }

    public ClusterChangeHandler() {
        this.metadata = null;
        this.config = null;
        this.enable = false;
        log = null;
    }

    public void initConsumerNetworkClient(ConsumerNetworkClient consumerNetworkClient) {
        this.consumerNetworkClient = consumerNetworkClient;
    }

    public static void markMM2() {
        isMM2 = true;
    }


    public synchronized boolean resetFederationAlias(MetadataResponse response) {
        if (!isFederationMode()) {
            return false;
        }
        // 打印一下当前连接集群的详情
        printCurrentClusterInfo();

        if (response == null) {
            return false;
        }
        // 如果当前已经设置了federationSeq，那么不需要重复设置，只有在集群切换时才允许再次修改
        if (federationSeq != -1) {
            return false;
        }
        List<RawTaggedField> rawTaggedFields = response.data().unknownTaggedFields();
        if (rawTaggedFields == null || rawTaggedFields.isEmpty()) {
            log.warn("somethings error, metadata request raw tagged empty");
            return false;
        }
        String local = new String(rawTaggedFields.get(0).data(), StandardCharsets.UTF_8);
        String remote = new String(rawTaggedFields.get(1).data(), StandardCharsets.UTF_8);
        ByteBuffer buffer = ByteBuffer.wrap(rawTaggedFields.get(2).data());
        federationLocalClusterAlias = local;
        federationRemoteClusterAlias = remote;
        federationSeq = buffer.getInt();
        log.info("switch federation local cluster {}, remote cluster {}, cluster seq {}",
                federationLocalClusterAlias, federationRemoteClusterAlias, federationSeq);
        return true;
    }

    public long epoch() {
        return epoch;
    }

    public boolean isFederationMode() {
        if (isMM2) {
            return false;
        }
        return enable;
    }

    /**
     * 标记某个node不可用
     *
     * @param nodeId        node
     */
    public void markNodeDisconnection(String nodeId) {
        if (!isFederationMode()) {
            return;
        }
        if (onMetadataReset) {
            return;
        }
        int nodeIdInt = Integer.parseInt(nodeId);
        // 我们后端的broker编号均是从1000开始的，因此框定其小于1000万
        if (nodeIdInt < 0 || nodeIdInt > 10000000) {
            log.warn("node {} mark disconnected, just ignore", nodeId);
            return;
        }
        Node node = metadata.fetch().nodeById(nodeIdInt);
        if (node != null) {
            disconnectNodes.add(nodeId);
            log.info("node {} marked disconnect, all disconnect nodes are {}", nodeId, disconnectNodes);
        } else {
            log.warn("node {} can not find", nodeId);
        }
    }

    public boolean allNodeCrashed() {
        if (!isFederationMode()) {
            return false;
        }
        int totalNodeNum = metadata.fetch().nodes().size();
        int disconnectSize = disconnectNodes.size();
        boolean allCrashed = disconnectSize > 0 && disconnectSize == totalNodeNum;
        if (allCrashed) {
            log.info("all nodes crashed, total node num {}, crash num {}", totalNodeNum, disconnectNodes.size());
        }
        return allCrashed;
    }

    /**
     * 标记某个node恢复
     *
     * @param nodeId    node
     */
    public void markNodeConnection(String nodeId) {
        if (!isFederationMode()) {
            return;
        }
        disconnectNodes.remove(nodeId);
        log.info("node {} marked connect, all disconnect nodes are {}", nodeId, disconnectNodes);
    }

    /**
     * 当前方法非线程安全，不过当前方法只会被producer的Sender线程调用，因此保证了线程安全
     */
    public synchronized void maybeResetMetadata() {
        maybeResetMetadata(null);
    }

    /**
     * 当前方法非线程安全，不过当前方法只会被consumer的main线程调用，因此保证了线程安全
     *
     * @param listener  变更元数据的监听器
     */
    public synchronized void maybeResetMetadata(ClusterChangeListener listener) {
        if (!isFederationMode()) {
            return;
        }

        if (allNodeCrashed()) {
            log.info("begin reset metadata");
            try {
                onMetadataReset = true;
                if (listener != null) {
                    listener.beforeChange();
                }
                doResetMetadata();
                if (listener != null) {
                    listener.afterChange();
                }
            } finally {
                onMetadataReset = false;
            }
        }
    }

    private void doResetMetadata() {
        if (!isFederationMode()) {
            return;
        }
        boolean switchSucceed = false;
        while (!switchSucceed) {
            // 标记位重置
            flagFieldReset();
            // 修改接入点
            alterEndpoint();
            // 真正同步元数据
            switchSucceed = syncMetadata();
        }
        epoch++;
    }

    private void flagFieldReset() {
        disconnectNodes.clear();
        allNodesDisconnectStartTime = -1;
        federationLocalClusterAlias = null;
        federationRemoteClusterAlias = null;
        federationSeq = -1;
    }

    private boolean syncMetadata() {
        // 这种情况是producer修改元数据的case，直接返回
        if (consumerNetworkClient == null) {
            return true;
        }
        Node node = consumerNetworkClient.leastLoadedNode();
        if (node == null) {
            log.warn("prepare switch cluster, but we can not find usable node, will retry, endpoint {}",
                    config.getList(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG));
            return false;
        }
        RequestFuture<ClientResponse> future = consumerNetworkClient.send(node, MetadataRequest.Builder.allTopics());
        boolean pollSuccess = consumerNetworkClient.poll(future, time.timer(Duration.ofSeconds(3)));

        if (pollSuccess && future.succeeded()) {
            MetadataResponse metadataResponse = (MetadataResponse) future.value().responseBody();
            return resetFederationAlias(metadataResponse);
        } else {
            log.warn("sync metadata failed, pollSuccess {}, future {}", pollSuccess, future);
            return false;
        }
    }

    /**
     * 确保同步集群的metadata数据，方法会阻塞
     */
    public void ensureSyncMetadata() {
        if (!isFederationMode()) {
            return;
        }
        boolean syncSucceed = false;
        while (!syncSucceed) {
            if (federationSeq != -1) {
                return;
            }
            if (allNodeCrashed()) {
                doResetMetadata();
                syncSucceed = true;
            } else {
                syncSucceed = syncMetadata();
            }
        }
    }

    /**
     * 仅仅修改Endpoint接入点，不会真正修改元数据
     */
    private void alterEndpoint() {
        List<Node> nodes = metadata.fetch().nodes();
        List<InetSocketAddress> addresses = ClientUtils.parseAndValidateAddresses(
                config.getList(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG),
                config.getString(ProducerConfig.CLIENT_DNS_LOOKUP_CONFIG));
        metadata.bootstrap(addresses);

        StringBuilder oldNodeAndPort = new StringBuilder();
        for (Node node : nodes) {
            oldNodeAndPort.append(node.host()).append(":").append(node.port()).append(",");
        }
        if (oldNodeAndPort.length() > 0) {
            oldNodeAndPort.deleteCharAt(oldNodeAndPort.length() - 1);
        }
        log.info("reset bootstrap metadata, old cluster endpoints: {}, new cluster endpoints {}",
                oldNodeAndPort, config.getList(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG));
    }

    public Set<String> appendFederationPrefix(Set<String> subscriptionTopics) {
        if (federationRemoteClusterAlias == null || federationRemoteClusterAlias.isEmpty()) {
            return subscriptionTopics;
        }
        Set<String> globalTopics = new HashSet<>(subscriptionTopics);
        for (String topic : subscriptionTopics) {
            if (!isRemoteTopic(topic)) {
                globalTopics.add(toRemoteTopic(topic));
            }
        }
        return globalTopics;
    }

    public Set<String> removeFederationTopics(Set<String> subscriptionTopics) {
        if (federationRemoteClusterAlias == null || federationRemoteClusterAlias.isEmpty()) {
            return subscriptionTopics;
        }
        Set<String> globalTopics = new HashSet<>(subscriptionTopics);
        globalTopics.removeIf(this::isRemoteTopic);
        return globalTopics;
    }

    public Set<TopicPartition> transUserToRealTopicPartition(Set<TopicPartition> partitions) {
        if (!isFederationMode()) {
            return partitions;
        }
        if (partitions == null || partitions.isEmpty()) {
            return partitions;
        }
        Set<TopicPartition> realTopicPartitions = new HashSet<>();
        for (TopicPartition userTopicPartition : partitions) {
            realTopicPartitions.add(transUserToRealTopicPartition(userTopicPartition));
        }
        return realTopicPartitions;
    }

    public Collection<TopicPartition> transUserToRealTopicPartition(Collection<TopicPartition> partitions) {
        if (!isFederationMode()) {
            return partitions;
        }
        if (partitions == null || partitions.isEmpty()) {
            return partitions;
        }
        Set<TopicPartition> realTopicPartitions = new HashSet<>();
        for (TopicPartition userTopicPartition : partitions) {
            realTopicPartitions.add(transUserToRealTopicPartition(userTopicPartition));
        }
        return realTopicPartitions;
    }

    /**
     *   ---------------------------------
     *  |   cluster1   |   cluster2     |
     *  ---------------------------------
     *  |       0       |       1       |
     *  ---------------------------------
     *  |       2       |       3       |
     *  ---------------------------------
     *  |       4       |       5       |
     *  ---------------------------------
     *  |       6       |       7       |
     *  ---------------------------------
     * @param userTopicPartition    用户定义的tp
     * @return  真正的tp
     */
    public TopicPartition transUserToRealTopicPartition(TopicPartition userTopicPartition) {
        if (!isFederationMode()) {
            return userTopicPartition;
        }
        String topic = userTopicPartition.topic();
        int partition = userTopicPartition.partition();
        if (isInnerTopic(topic)) {
            return userTopicPartition;
        }
        if (isRemoteTopic(topic)) {
            return userTopicPartition;
        }
        boolean isOriginTopic;
        if (federationSeq == 1) {
            isOriginTopic = partition % 2 == 0;
        } else {
            isOriginTopic = partition % 2 == 1;
        }

        if (isOriginTopic) {
            if (federationSeq == 1) {
                return new TopicPartition(topic, partition / 2);
            } else {
                return new TopicPartition(topic, (partition - 1) / 2);
            }
        } else {
            if (federationSeq == 1) {
                return new TopicPartition(toRemoteTopic(topic), (partition - 1) / 2);
            } else {
                return new TopicPartition(toRemoteTopic(topic), (partition) / 2);
            }
        }
    }

    public <V> Map<TopicPartition, V> transRealToUserTopicPartition(Map<TopicPartition, V> realPartitions) {
        if (!isFederationMode()) {
            return realPartitions;
        }
        if (realPartitions == null || realPartitions.isEmpty()) {
            return realPartitions;
        }
        Map<TopicPartition, V> resultMap = new HashMap<>();
        for (Map.Entry<TopicPartition, V> entry : realPartitions.entrySet()) {
            TopicPartition realTopicPartition = transRealToUserTopicPartition(entry.getKey());
            resultMap.put(realTopicPartition, entry.getValue());
        }
        return resultMap;
    }

    public List<PartitionInfo> transRealToUserTopicPartition(List<PartitionInfo> realPartitions) {
        if (!isFederationMode()) {
            return realPartitions;
        }
        if (realPartitions == null || realPartitions.isEmpty()) {
            return realPartitions;
        }
        List<PartitionInfo> userTopicPartitions = new ArrayList<>();
        for (PartitionInfo realTopicPartition : realPartitions) {
            userTopicPartitions.add(transRealToUserTopicPartition(realTopicPartition));
        }
        return userTopicPartitions;
    }


    public Set<TopicPartition> transRealToUserTopicPartition(Set<TopicPartition> realPartitions) {
        if (!isFederationMode()) {
            return realPartitions;
        }
        if (realPartitions == null || realPartitions.isEmpty()) {
            return realPartitions;
        }
        Set<TopicPartition> userTopicPartitions = new HashSet<>();
        for (TopicPartition realTopicPartition : realPartitions) {
            userTopicPartitions.add(transRealToUserTopicPartition(realTopicPartition));
        }
        return userTopicPartitions;
    }

    public Collection<TopicPartition> transRealToUserTopicPartition(Collection<TopicPartition> realPartitions) {
        if (realPartitions == null || realPartitions.isEmpty()) {
            return realPartitions;
        }
        Set<TopicPartition> userTopicPartitions = new HashSet<>();
        for (TopicPartition realTopicPartition : realPartitions) {
            userTopicPartitions.add(transRealToUserTopicPartition(realTopicPartition));
        }
        return userTopicPartitions;
    }

    public TopicPartition transRealToUserTopicPartition(TopicPartition realTopicPartition) {
        if (!isFederationMode()) {
            return realTopicPartition;
        }
        String topic = realTopicPartition.topic();
        int partition = realTopicPartition.partition();
        if (isInnerTopic(topic)) {
            return realTopicPartition;
        }
        boolean isOriginTopic = !isRemoteTopic(topic);

        if (isOriginTopic) {
            if (federationSeq == 1) {
                return new TopicPartition(topic, partition * 2);
            } else {
                return new TopicPartition(topic, partition * 2 + 1);
            }
        } else {
            topic = toLocalTopic(topic);
            if (federationSeq == 1) {
                return new TopicPartition(topic, partition * 2 + 1);
            } else {
                return new TopicPartition(topic, partition * 2);
            }
        }
    }

    public PartitionInfo transRealToUserTopicPartition(PartitionInfo partitionInfo) {
        if (!isFederationMode()) {
            return partitionInfo;
        }
        String topic = partitionInfo.topic();
        int partition = partitionInfo.partition();
        Node leader = partitionInfo.leader();
        Node[] replicas = partitionInfo.replicas();
        Node[] inSyncReplicas = partitionInfo.inSyncReplicas();
        Node[] offlineReplicas = partitionInfo.offlineReplicas();
        boolean isOriginTopic = !isRemoteTopic(topic);

        if (isOriginTopic) {
            if (federationSeq == 1) {
                return new PartitionInfo(topic, partition * 2, leader, replicas, inSyncReplicas, offlineReplicas);
            } else {
                return new PartitionInfo(topic, partition * 2 + 1, leader, replicas, inSyncReplicas, offlineReplicas);
            }
        } else {
            topic = toLocalTopic(topic);
            if (federationSeq == 1) {
                return new PartitionInfo(topic, partition * 2 + 1, leader, replicas, inSyncReplicas, offlineReplicas);
            } else {
                return new PartitionInfo(topic, partition * 2, leader, replicas, inSyncReplicas, offlineReplicas);
            }
        }
    }

    public <V> Map<TopicPartition, V> transUserToRealTopicPartition(Map<TopicPartition, V> partitionMap) {
        if (!isFederationMode()) {
            return partitionMap;
        }
        if (partitionMap == null || partitionMap.isEmpty()) {
            return partitionMap;
        }
        Map<TopicPartition, V> resultMap = new HashMap<>();
        for (Map.Entry<TopicPartition, V> entry : partitionMap.entrySet()) {
            TopicPartition realTopicPartition = transUserToRealTopicPartition(entry.getKey());
            resultMap.put(realTopicPartition, entry.getValue());
        }
        return resultMap;
    }

    public boolean isRemoteTopic(String topic) {
        return topic.startsWith(federationRemoteClusterAlias + ".");
    }

    public String toRemoteTopic(String topic) {
        if (!isFederationMode()) {
            return topic;
        }
        if (federationRemoteClusterAlias == null || federationRemoteClusterAlias.isEmpty()) {
            throw new RuntimeException("federation remote cluster alias is empty");
        }
        return federationRemoteClusterAlias + "." + topic;
    }

    private String toLocalTopic(String remoteTopic) {
        String prefix = federationRemoteClusterAlias + ".";
        if (remoteTopic.startsWith(prefix)) {
            return remoteTopic.substring(prefix.length());
        }
        return remoteTopic;
    }

    public boolean isInnerTopic(String topic) {
        return topic.startsWith("mm2-") || topic.equals("heartbeats") || innerTopics.contains(topic);
    }

    /**
     * 打印当前连接的集群信息，只会被main线程调用，最多每隔1分钟打印一次
     */
    private void printCurrentClusterInfo() {
        long now = System.currentTimeMillis();
        if (lastPrintLogTimestamp == -1 || (now - lastPrintLogTimestamp) > 60_000) {
            lastPrintLogTimestamp = now;
            log.info("current federation local cluster {}, remote cluster {}, cluster seq {}",
                    federationLocalClusterAlias, federationRemoteClusterAlias, federationSeq);
        }
    }


    public interface ClusterChangeListener {
        default void beforeChange() {}
        default void afterChange() {}
    }
}
