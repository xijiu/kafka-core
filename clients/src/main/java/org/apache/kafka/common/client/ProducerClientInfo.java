package org.apache.kafka.common.client;

import org.apache.kafka.clients.admin.ListProducersResult;

import java.util.Objects;
import java.util.Set;

public class ProducerClientInfo {
    private String clientId;
    private String connectionId;
    private String userName;
    private Set<ListProducersResult.ProducerTopic> topics;
    private String producerConfiguration;
    private String clientHost;


    public String getClientHost() {
        return clientHost;
    }

    public void setClientHost(String clientHost) {
        this.clientHost = clientHost;
    }

    public String getClientId() {
        return clientId;
    }

    public void setClientId(String clientId) {
        this.clientId = clientId;
    }

    public String getConnectionId() {
        return connectionId;
    }

    public void setConnectionId(String connectionId) {
        this.connectionId = connectionId;
    }

    public String getUserName() {
        return userName;
    }

    public void setUserName(String userName) {
        this.userName = userName;
    }

    public Set<ListProducersResult.ProducerTopic> getTopics() {
        return topics;
    }

    public void setTopics(Set<ListProducersResult.ProducerTopic> topics) {
        this.topics = topics;
    }

    public String getProducerConfiguration() {
        return producerConfiguration;
    }

    public void setProducerConfiguration(String producerConfiguration) {
        this.producerConfiguration = producerConfiguration;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        ProducerClientInfo that = (ProducerClientInfo) o;
        return Objects.equals(clientId, that.clientId) &&
                Objects.equals(connectionId, that.connectionId) &&
                Objects.equals(userName, that.userName) &&
                Objects.equals(topics, that.topics) &&
                Objects.equals(clientHost, that.clientHost) &&
                Objects.equals(producerConfiguration, that.producerConfiguration);
    }

    @Override
    public int hashCode() {
        return Objects.hash(clientId, connectionId, userName, topics, producerConfiguration, clientHost);
    }
}


