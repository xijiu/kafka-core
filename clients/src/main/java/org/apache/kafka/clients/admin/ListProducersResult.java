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

package org.apache.kafka.clients.admin;

import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.annotation.InterfaceStability;

import java.util.List;
import java.util.Objects;

/**
 * The result of the {@link Admin#listProducers} call.
 * <p>
 * The API of this class is evolving, see {@link Admin} for details.
 */
@InterfaceStability.Evolving
public class ListProducersResult {
    private final KafkaFuture<List<ProducerInfo>> future;

    ListProducersResult(KafkaFuture<List<ProducerInfo>> future) {
        this.future = future;
    }

    public KafkaFuture<List<ProducerInfo>> all() {
        return future;
    }

    public static class ProducerInfo {
        private final String clientId;
        private final String connectionId;
        private final String userName;
        private final String securityProtocol;
        private final String clientHost;
        private final List<ProducerTopic> topics;
        private final int brokerId;
        private final String acks;
        private final int timeoutMs;

        public ProducerInfo(String clientId, String connectionId, String userName, String securityProtocol, String clientHost, List<ProducerTopic> topics, int brokerId, String acks, int timeoutMs) {
            this.clientId = clientId;
            this.userName = userName;
            this.securityProtocol = securityProtocol;
            this.topics = topics;
            this.clientHost = clientHost;
            this.connectionId = connectionId;
            this.brokerId = brokerId;
            this.acks = acks;
            this.timeoutMs = timeoutMs;
        }

        public String clientHost() {
            return clientHost;
        }

        public String connectionId() {
            return connectionId;
        }

        public String clientId() {
            return clientId;
        }

        public String userName() {
            return userName;
        }

        public String securityProtocol() {
            return securityProtocol;
        }

        public int timeoutMs() {
            return timeoutMs;
        }

        public String acks() {
            return acks;
        }

        public List<ProducerTopic> topics() {
            return topics;
        }

        public int brokerId() {
            return brokerId;
        }
    }

    public static class ProducerTopic {
        private final String topic;
        private final int partition;
        private final int brokerId;

        public ProducerTopic(String topic, int partition, int brokerId) {
            this.topic = topic;
            this.partition = partition;
            this.brokerId = brokerId;
        }

        public String topic() {
            return topic;
        }

        public int partition() {
            return partition;
        }

        public int brokerId() {
            return brokerId;
        }

        @Override
        public int hashCode() {
            return Objects.hash(topic, partition, brokerId);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            ProducerTopic that = (ProducerTopic) o;
            return partition == that.partition &&
                    brokerId == that.brokerId &&
                    Objects.equals(topic, that.topic);
        }
    }
}
