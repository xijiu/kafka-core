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

import org.apache.kafka.common.message.FederationHeartbeatRequestData;
import org.apache.kafka.common.message.FederationHeartbeatResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.Errors;

import java.nio.ByteBuffer;

public class FederationHeartbeatRequest extends AbstractControlRequest {

    public static class Builder extends AbstractControlRequest.Builder<FederationHeartbeatRequest> {
        private final int heartbeatType;

        public Builder(short version, int controllerId, int controllerEpoch, long brokerEpoch, int heartbeatType) {
            super(ApiKeys.FEDERATION_HEARTBEAT, version, controllerId, controllerEpoch, brokerEpoch);
            this.heartbeatType = heartbeatType;
        }

        @Override
        public FederationHeartbeatRequest build(short version) {
            FederationHeartbeatRequestData data = new FederationHeartbeatRequestData()
                    .setControllerId(controllerId)
                    .setControllerEpoch(controllerEpoch)
                    .setBrokerEpoch(brokerEpoch)
                    .setHeartbeatType(heartbeatType);

            return new FederationHeartbeatRequest(data, version);
        }

        @Override
        public String toString() {
            StringBuilder bld = new StringBuilder();
            bld.append("(type=LeaderAndIsRequest")
                .append(", controllerId=").append(controllerId)
                .append(", controllerEpoch=").append(controllerEpoch)
                .append(", brokerEpoch=").append(brokerEpoch)
                .append(", heartbeatType=").append(heartbeatType)
                .append(")");
            return bld.toString();

        }
    }

    private final FederationHeartbeatRequestData data;

    FederationHeartbeatRequest(FederationHeartbeatRequestData data, short version) {
        super(ApiKeys.FEDERATION_HEARTBEAT, version);
        this.data = data;
    }

    @Override
    public FederationHeartbeatResponse getErrorResponse(int throttleTimeMs, Throwable e) {
        FederationHeartbeatResponseData responseData = new FederationHeartbeatResponseData();
        Errors error = Errors.forException(e);
        responseData.setErrorCode(error.code());

        return new FederationHeartbeatResponse(responseData, version());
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

    public int heartbeatType() {
        return data.heartbeatType();
    }


    @Override
    public FederationHeartbeatRequestData data() {
        return data;
    }

    public static FederationHeartbeatRequest parse(ByteBuffer buffer, short version) {
        return new FederationHeartbeatRequest(new FederationHeartbeatRequestData(new ByteBufferAccessor(buffer), version), version);
    }
}
