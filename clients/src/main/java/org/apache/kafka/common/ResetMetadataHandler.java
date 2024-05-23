package org.apache.kafka.common;

import org.apache.kafka.clients.ClientUtils;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.internals.ProducerMetadata;
import org.apache.kafka.common.utils.LogContext;
import org.slf4j.Logger;

import java.net.InetSocketAddress;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Semaphore;

/**
 * 重置元数据处理器
 */
public class ResetMetadataHandler {
    private final Logger log;
    private long allNodesDisconnectStartTime = -1L;
    private final Semaphore semaphore = new Semaphore(Integer.MAX_VALUE);
    private final Set<String> disconnectNodes = new HashSet<>();
    private final ProducerMetadata metadata;
    private volatile boolean prepareResetMetadata = false;
    private final ProducerConfig config;


    public ResetMetadataHandler(ProducerMetadata metadata, ProducerConfig config, LogContext logContext) {
        this.metadata = metadata;
        this.config = config;
        log = logContext.logger(ResetMetadataHandler.class);
    }

    public void waitMetadataUpdate() {
//        if (prepareResetMetadata) {
//            try {
//                semaphore.acquire();
//            } catch (InterruptedException e) {
//                throw new RuntimeException(e);
//            }
//        }
    }

    /**
     * 标记某个node不可用
     *
     * @param nodeId        node
     */
    public void markNodeDisconnection(String nodeId) {
        disconnectNodes.add(nodeId);
        int totalNodeNum = metadata.fetch().nodes().size();
        if (totalNodeNum == disconnectNodes.size()) {
            if (allNodesDisconnectStartTime == -1) {
                allNodesDisconnectStartTime = System.currentTimeMillis();
            }
        }
        log.info("node {} marked disconnect, all disconnect nodes are {}", nodeId, disconnectNodes);
    }

    /**
     * 标记某个node恢复
     *
     * @param nodeId    node
     */
    public void markNodeConnection(String nodeId) {
        allNodesDisconnectStartTime = -1;
        disconnectNodes.remove(nodeId);
        log.info("node {} marked connect, all disconnect nodes are {}", nodeId, disconnectNodes);
    }

    /**
     * 可能需要重置元数据
     */
    public void maybeResetMetadata() {
        int totalNodeNum = metadata.fetch().nodes().size();
        if (totalNodeNum == disconnectNodes.size()) {
            doResetMetadata();
            allNodesDisconnectStartTime = -1;
        }
    }

    private void doResetMetadata() {
        List<InetSocketAddress> addresses = ClientUtils.parseAndValidateAddresses(
                config.getList(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG),
                config.getString(ProducerConfig.CLIENT_DNS_LOOKUP_CONFIG));
        metadata.bootstrap(addresses);
        log.info("reset bootstrap metadata, endpoint: {}", ProducerConfig.BOOTSTRAP_SERVERS_CONFIG);
    }

}
