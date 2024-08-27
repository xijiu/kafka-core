package org.apache.kafka.common.requests;

import org.apache.kafka.common.message.ListProducersResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.Errors;

import java.nio.ByteBuffer;
import java.util.Map;

public class ListProducersResponse extends AbstractResponse {

    private final ListProducersResponseData data;

    public ListProducersResponse(ListProducersResponseData data) {
        super(ApiKeys.LIST_PRODUCERS);
        this.data = data;
    }

    @Override
    public ListProducersResponseData data() {
        return data;
    }

    public static ListProducersResponse parse(ByteBuffer buffer, short version) {
        return new ListProducersResponse(new ListProducersResponseData(new ByteBufferAccessor(buffer), version));
    }


    @Override
    public Map<Errors, Integer> errorCounts() {
        return errorCounts(Errors.forCode(data.errorCode()));
    }

    @Override
    public int throttleTimeMs() {
        return data.throttleTimeMs();
    }
}
