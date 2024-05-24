package org.apache.kafka.common;

import org.apache.kafka.clients.ClientUtils;
import org.apache.kafka.clients.Metadata;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.internals.Sender;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.protocol.types.RawTaggedField;
import org.apache.kafka.common.requests.MetadataResponse;
import org.apache.kafka.common.utils.LogContext;
import org.slf4j.Logger;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.List;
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
    private volatile boolean prepareResetMetadata = false;
    private final AbstractConfig config;
    private final boolean enable;
    private volatile String federationLocalClusterAlias;
    private volatile String federationRemoteClusterAlias;
    private long epoch = 0;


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


    public synchronized void resetFederationAlias(MetadataResponse response) {
        if (!enable) {
            return;
        }
        if (response == null) {
            return;
        }
        List<RawTaggedField> rawTaggedFields = response.data().unknownTaggedFields();
        if (rawTaggedFields == null || rawTaggedFields.size() != 2) {
            return;
        }
        String local = new String(rawTaggedFields.get(0).data(), StandardCharsets.UTF_8);
        String remote = new String(rawTaggedFields.get(1).data(), StandardCharsets.UTF_8);
        federationLocalClusterAlias = local;
        federationRemoteClusterAlias = remote;
        System.out.println(String.format("for test ::: federation local cluster %s, remote cluster %s", federationLocalClusterAlias, federationRemoteClusterAlias));
    }

    /**
     * 标记某个node不可用
     *
     * @param nodeId        node
     */
    public void markNodeDisconnection(String nodeId) {
        if (!enable) {
            return;
        }
        disconnectNodes.add(nodeId);
//        int totalNodeNum = metadata.fetch().nodes().size();
//        if (totalNodeNum == disconnectNodes.size()) {
//            if (allNodesDisconnectStartTime == -1) {
//                allNodesDisconnectStartTime = System.currentTimeMillis();
//            }
//        }
        System.out.println("for test ::: markNodeDisconnection, nodeId " + nodeId);
        log.info("node {} marked disconnect, all disconnect nodes are {}", nodeId, disconnectNodes);
    }

    public boolean allNodeCrashed() {
        int totalNodeNum = metadata.fetch().nodes().size();
        return disconnectNodes.size() == totalNodeNum;
    }

    /**
     * 标记某个node恢复
     *
     * @param nodeId    node
     */
    public void markNodeConnection(String nodeId) {
        if (!enable) {
            return;
        }
        disconnectNodes.remove(nodeId);
        System.out.println("for test ::: markNodeConnection, nodeId " + nodeId);
        log.info("node {} marked connect, all disconnect nodes are {}", nodeId, disconnectNodes);
    }

    /**
     * 当前方法非线程安全，不过当前方法只会被producer的Sender线程调用，因此保证了线程安全
     */
    public void maybeResetMetadata() {
        maybeResetMetadata(null);
    }

    /**
     * 当前方法非线程安全，不过当前方法只会被consumer的main线程调用，因此保证了线程安全
     *
     * @param listener  变更元数据的监听器
     */
    public void maybeResetMetadata(ClusterChangeListener listener) {
        if (!enable) {
            return;
        }

        int totalNodeNum = metadata.fetch().nodes().size();
        if (totalNodeNum == disconnectNodes.size()) {
            if (listener != null) {
                listener.beforeChange();
            }
            disconnectNodes.clear();
            allNodesDisconnectStartTime = -1;
            federationLocalClusterAlias = null;
            federationRemoteClusterAlias = null;
            doResetMetadata();
            epoch++;
            if (listener != null) {
                listener.afterChange();
            }
        }
    }

    private void doResetMetadata() {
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
        System.out.println(String.format("reset bootstrap metadata, old cluster endpoints: %s, new cluster endpoints %s", oldNodeAndPort, config.getList(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG)));
        log.info("reset bootstrap metadata, old cluster endpoints: {}, new cluster endpoints {}",
                oldNodeAndPort, config.getList(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG));
    }

    public Set<String> appendFederationPrefix(Set<String> subscriptionTopics) {
        if (federationRemoteClusterAlias == null || federationRemoteClusterAlias.isEmpty()) {
            return subscriptionTopics;
        }
        Set<String> globalTopics = new HashSet<>(subscriptionTopics);
        for (String topic : subscriptionTopics) {
            if (!topic.startsWith(federationRemoteClusterAlias + ".")) {
                globalTopics.add(federationRemoteClusterAlias + "." + topic);
            }
        }
        return globalTopics;
    }

    public Set<String> removeFederationTopics(Set<String> subscriptionTopics) {
        if (federationRemoteClusterAlias == null || federationRemoteClusterAlias.isEmpty()) {
            return subscriptionTopics;
        }
        Set<String> globalTopics = new HashSet<>(subscriptionTopics);
        globalTopics.removeIf(topic -> topic.startsWith(federationRemoteClusterAlias + "."));
        return globalTopics;
    }

    public interface ClusterChangeListener {
        default void beforeChange() {}
        default void afterChange() {}
    }
}
