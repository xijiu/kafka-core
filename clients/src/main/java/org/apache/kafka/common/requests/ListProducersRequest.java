package org.apache.kafka.common.requests;

import org.apache.kafka.common.message.ListProducersRequestData;
import org.apache.kafka.common.message.ListProducersResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ByteBufferAccessor;

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.List;


public class ListProducersRequest extends AbstractRequest {

    public static class Builder extends AbstractRequest.Builder<ListProducersRequest> {
        private final List<String> topics;

        public Builder(List<String> topics) {
            super(ApiKeys.LIST_PRODUCERS);
            this.topics = topics;
        }

        @Override
        public ListProducersRequest build(short version) {
            return new ListProducersRequest(new ListProducersRequestData().setTopics(topics), version);
        }

        @Override
        public String toString() {
            return "ListProducersRequest.Builder(topics=" + topics + ")";
        }
    }

    private final ListProducersRequestData data;

    public ListProducersRequest(ListProducersRequestData data, short version) {
        super(ApiKeys.LIST_PRODUCERS, version);
        this.data = data;
    }

    @Override
    public ListProducersRequestData data() {
        return data;
    }

    public static ListProducersRequest parse(ByteBuffer buffer, short version) {
        return new ListProducersRequest(new ListProducersRequestData(new ByteBufferAccessor(buffer), version), version);
    }


    @Override
    public AbstractResponse getErrorResponse(int throttleTimeMs, Throwable e) {
        ListProducersResponseData listProducersResponseData = new ListProducersResponseData()
                .setProducers(Collections.emptyList());
        return new ListProducersResponse(listProducersResponseData);
    }
}
