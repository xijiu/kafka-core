package org.apache.kafka.common.client;

import org.apache.kafka.common.message.ListConsumersResponseData;
import org.apache.kafka.common.message.ListProducersResponseData;

import java.util.HashMap;
import java.util.Map;

public class ClientState {
    private static final ClientState INSTANCE = new ClientState();
    private Map<String, ListProducersResponseData.ProducerDescription> producerDescriptionMap;
    private Map<String, ListConsumersResponseData.ConsumerDescription> consumerDescriptionMap;

    private ClientState() {
        producerDescriptionMap = new HashMap<>();
        consumerDescriptionMap = new HashMap<>();
    }

    public static ClientState getInstance() {
        return INSTANCE;
    }

    public Map<String, ListProducersResponseData.ProducerDescription>  getProducerDescriptionMap() {
        return producerDescriptionMap;
    }

    public Map<String, ListConsumersResponseData.ConsumerDescription>  getConsumerDescriptionMap() {
        return consumerDescriptionMap;
    }
}
