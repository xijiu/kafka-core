package org.apache.kafka.common.requests;

import org.apache.kafka.common.message.ListConsumersResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.Errors;

import java.nio.ByteBuffer;
import java.util.Map;

public class ListConsumersResponse extends AbstractResponse {

    private final ListConsumersResponseData data;

    public ListConsumersResponse(ListConsumersResponseData data) {
        super(ApiKeys.LIST_CONSUMERS);
        this.data = data;
    }

    @Override
    public ListConsumersResponseData data() {
        return data;
    }

    public static ListConsumersResponse parse(ByteBuffer buffer, short version) {
        return new ListConsumersResponse(new ListConsumersResponseData(new ByteBufferAccessor(buffer), version));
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
