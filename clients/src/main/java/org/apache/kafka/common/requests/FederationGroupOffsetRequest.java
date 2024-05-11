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

import org.apache.kafka.common.message.FederationGroupOffsetRequestData;
import org.apache.kafka.common.message.FederationGroupOffsetResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.Errors;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

public class FederationGroupOffsetRequest extends AbstractControlRequest {

    public static class Builder extends AbstractControlRequest.Builder<FederationGroupOffsetRequest> {
        private final List<FederationGroupOffsetRequestData.GroupOffsetRequest> groupOffsets;

        /** 请求类型
         * 1-去对应的leader拉取数据，这个时候groupOffsets是空的。
         * 2-向所有broker广播group offset，这个时候groupOffsets应该是有值的
         */
        private final int requestType;

        public Builder(short version, int controllerId, int controllerEpoch, long brokerEpoch, int requestType,
                       List<FederationGroupOffsetRequestData.GroupOffsetRequest> groupOffsets) {
            super(ApiKeys.FEDERATION_GROUP_OFFSET, version, controllerId, controllerEpoch, brokerEpoch);
            this.requestType = requestType;
            if (groupOffsets == null) {
                groupOffsets = new ArrayList<>();
            }
            this.groupOffsets = groupOffsets;
        }

        @Override
        public FederationGroupOffsetRequest build(short version) {
            FederationGroupOffsetRequestData data = new FederationGroupOffsetRequestData()
                    .setControllerId(controllerId)
                    .setControllerEpoch(controllerEpoch)
                    .setBrokerEpoch(brokerEpoch)
                    .setRequestType(requestType)
                    .setGroupOffsets(groupOffsets);

            return new FederationGroupOffsetRequest(data, version);
        }

        @Override
        public String toString() {
            StringBuilder bld = new StringBuilder();
            bld.append("(type=FederationGroupOffsetRequest")
                .append(", controllerId=").append(controllerId)
                .append(", controllerEpoch=").append(controllerEpoch)
                .append(", brokerEpoch=").append(brokerEpoch)
                .append(", requestType=").append(requestType)
                .append(", groupOffsets=").append(groupOffsets)
                .append(")");
            return bld.toString();

        }
    }

    private final FederationGroupOffsetRequestData data;

    FederationGroupOffsetRequest(FederationGroupOffsetRequestData data, short version) {
        super(ApiKeys.FEDERATION_GROUP_OFFSET, version);
        this.data = data;
    }

    @Override
    public FederationGroupOffsetResponse getErrorResponse(int throttleTimeMs, Throwable e) {
        FederationGroupOffsetResponseData responseData = new FederationGroupOffsetResponseData();
        Errors error = Errors.forException(e);
        responseData.setErrorCode(error.code());

        return new FederationGroupOffsetResponse(responseData, version());
    }

    @Override
    public int controllerId() {
        return data.controllerId();
    }

    @Override
    public int controllerEpoch() {
        return data.controllerEpoch();
    }

    @Override
    public long brokerEpoch() {
        return data.brokerEpoch();
    }
    public long requestType() {
        return data.requestType();
    }

    public List<FederationGroupOffsetRequestData.GroupOffsetRequest> groupOffsets() {
        return data.groupOffsets();
    }


    @Override
    public FederationGroupOffsetRequestData data() {
        return data;
    }

    public static FederationGroupOffsetRequest parse(ByteBuffer buffer, short version) {
        return new FederationGroupOffsetRequest(new FederationGroupOffsetRequestData(new ByteBufferAccessor(buffer), version), version);
    }
}
