package org.apache.kafka.common.client;

import java.util.Objects;

public class ConsumerClientInfo {
    private String clientId;
    private String connectionId;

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

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        ConsumerClientInfo that = (ConsumerClientInfo) o;
        return Objects.equals(clientId, that.clientId) &&
                Objects.equals(connectionId, that.connectionId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(clientId, connectionId);
    }

    @Override
    public String toString() {
        return "ConsumerClientInfo{" +
                "clientId='" + clientId + '\'' +
                ", connectionId='" + connectionId + '\'' +
                '}';
    }
}
