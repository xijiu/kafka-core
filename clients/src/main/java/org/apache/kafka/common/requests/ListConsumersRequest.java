package org.apache.kafka.common.requests;

import org.apache.kafka.common.message.ListConsumersRequestData;
import org.apache.kafka.common.message.ListConsumersResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ByteBufferAccessor;

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.List;


public class ListConsumersRequest extends AbstractRequest {

    public static class Builder extends AbstractRequest.Builder<ListConsumersRequest> {
        private final List<String> topics;

        public Builder(List<String> topics) {
            super(ApiKeys.LIST_CONSUMERS);
            this.topics = topics;
        }

        @Override
        public ListConsumersRequest build(short version) {
            return new ListConsumersRequest(new ListConsumersRequestData().setTopics(topics), version);
        }

        @Override
        public String toString() {
            return "ListConsumersRequest.Builder(topics=" + topics + ")";
        }
    }

    private final ListConsumersRequestData data;

    public ListConsumersRequest(ListConsumersRequestData data, short version) {
        super(ApiKeys.LIST_CONSUMERS, version);
        this.data = data;
    }

    @Override
    public ListConsumersRequestData data() {
        return data;
    }

    public static ListConsumersRequest parse(ByteBuffer buffer, short version) {
        return new ListConsumersRequest(new ListConsumersRequestData(new ByteBufferAccessor(buffer), version), version);
    }


    @Override
    public AbstractResponse getErrorResponse(int throttleTimeMs, Throwable e) {
        ListConsumersResponseData listConsumersResponseData = new ListConsumersResponseData()
                .setConsumers(Collections.emptyList());
        return new ListConsumersResponse(listConsumersResponseData);
    }
}
