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
package org.apache.kafka.common.requests;

import org.apache.kafka.common.message.FederationOffsetMappingRequestData;
import org.apache.kafka.common.message.FederationOffsetMappingResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.Errors;

import java.nio.ByteBuffer;

public class FederationOffsetMappingRequest extends AbstractRequest {

    public enum Type {
        SourceToTarget(1),
        TargetToSource(2);

        public final int val;
        Type(int val) {
            this.val = val;
        }
    }

    public static class Builder extends AbstractRequest.Builder<FederationOffsetMappingRequest> {
        private final int leaderEpoch;
        private final String topic;
        private final int partition;
        private final long offset;
        private final int type;

        public Builder(int leaderEpoch, String topic, int partition, long offset, int type) {
            super(ApiKeys.FEDERATION_OFFSET_MAPPING, (short) 0);
            this.leaderEpoch = leaderEpoch;
            this.topic = topic;
            this.partition = partition;
            this.offset = offset;
            this.type = type;
        }

        @Override
        public FederationOffsetMappingRequest build(short version) {
            FederationOffsetMappingRequestData data = new FederationOffsetMappingRequestData()
                    .setLeaderEpoch(leaderEpoch)
                    .setTopic(topic)
                    .setPartition(partition)
                    .setOffset(offset)
                    .setType(type);

            return new FederationOffsetMappingRequest(data);
        }

        @Override
        public String toString() {
            StringBuilder bld = new StringBuilder();
            bld.append("(type=FederationOffsetMappingRequest")
                .append(", leaderEpoch=").append(leaderEpoch)
                .append(", topic=").append(topic)
                .append(", partition=").append(partition)
                .append(", offset=").append(offset)
                .append(", type=").append(type)
                .append(")");
            return bld.toString();

        }
    }

    private final FederationOffsetMappingRequestData data;

    FederationOffsetMappingRequest(FederationOffsetMappingRequestData data) {
        super(ApiKeys.FEDERATION_OFFSET_MAPPING, (short) 0);
        this.data = data;
    }

    @Override
    public FederationOffsetMappingResponse getErrorResponse(int throttleTimeMs, Throwable e) {
        FederationOffsetMappingResponseData responseData = new FederationOffsetMappingResponseData();
        Errors error = Errors.forException(e);
        responseData.setErrorCode(error.code());

        return new FederationOffsetMappingResponse(responseData);
    }


    @Override
    public FederationOffsetMappingRequestData data() {
        return data;
    }

    public static FederationOffsetMappingRequest parse(ByteBuffer buffer, short version) {
        return new FederationOffsetMappingRequest(new FederationOffsetMappingRequestData(new ByteBufferAccessor(buffer), version));
    }
}
