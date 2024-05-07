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

import org.apache.kafka.common.message.FederationSyncOffsetRequestData;
import org.apache.kafka.common.message.FederationSyncOffsetResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.Errors;

import java.nio.ByteBuffer;

public class FederationSyncOffsetRequest extends AbstractControlRequest {

    public static class Builder extends AbstractControlRequest.Builder<FederationSyncOffsetRequest> {

        public Builder(short version, int controllerId, int controllerEpoch, long brokerEpoch) {
            super(ApiKeys.FEDERATION_SYNC_OFFSET, version, controllerId, controllerEpoch, brokerEpoch);
        }

        @Override
        public FederationSyncOffsetRequest build(short version) {
            FederationSyncOffsetRequestData data = new FederationSyncOffsetRequestData()
                    .setControllerId(controllerId)
                    .setControllerEpoch(controllerEpoch)
                    .setBrokerEpoch(brokerEpoch);

            return new FederationSyncOffsetRequest(data, version);
        }

        @Override
        public String toString() {
            StringBuilder bld = new StringBuilder();
            bld.append("(type=LeaderAndIsRequest")
                .append(", controllerId=").append(controllerId)
                .append(", controllerEpoch=").append(controllerEpoch)
                .append(", brokerEpoch=").append(brokerEpoch)
                .append(")");
            return bld.toString();

        }
    }

    private final FederationSyncOffsetRequestData data;

    FederationSyncOffsetRequest(FederationSyncOffsetRequestData data, short version) {
        super(ApiKeys.FEDERATION_SYNC_OFFSET, version);
        this.data = data;
    }

    @Override
    public FederationSyncOffsetResponse getErrorResponse(int throttleTimeMs, Throwable e) {
        FederationSyncOffsetResponseData responseData = new FederationSyncOffsetResponseData();
        Errors error = Errors.forException(e);
        responseData.setErrorCode(error.code());

        return new FederationSyncOffsetResponse(responseData, version());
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


    @Override
    public FederationSyncOffsetRequestData data() {
        return data;
    }

    public static FederationSyncOffsetRequest parse(ByteBuffer buffer, short version) {
        return new FederationSyncOffsetRequest(new FederationSyncOffsetRequestData(new ByteBufferAccessor(buffer), version), version);
    }
}
