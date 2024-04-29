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

import org.apache.kafka.common.message.FederationClusterStateRequestData;
import org.apache.kafka.common.message.FederationClusterStateResponseData;
import org.apache.kafka.common.message.FederationHeartbeatRequestData;
import org.apache.kafka.common.message.FederationHeartbeatResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.Errors;

import java.nio.ByteBuffer;

public class FederationClusterStateRequest extends AbstractControlRequest {

    public static class Builder extends AbstractControlRequest.Builder<FederationClusterStateRequest> {
        private final int clusterState;

        public Builder(short version, int controllerId, int controllerEpoch, long brokerEpoch, int clusterState) {
            super(ApiKeys.FEDERATION_HEARTBEAT, version, controllerId, controllerEpoch, brokerEpoch);
            this.clusterState = clusterState;
        }

        @Override
        public FederationClusterStateRequest build(short version) {
            FederationClusterStateRequestData data = new FederationClusterStateRequestData()
                    .setControllerId(controllerId)
                    .setControllerEpoch(controllerEpoch)
                    .setBrokerEpoch(brokerEpoch)
                    .setClusterState(clusterState);

            return new FederationClusterStateRequest(data, version);
        }

        @Override
        public String toString() {
            StringBuilder bld = new StringBuilder();
            bld.append("(type=LeaderAndIsRequest")
                .append(", controllerId=").append(controllerId)
                .append(", controllerEpoch=").append(controllerEpoch)
                .append(", brokerEpoch=").append(brokerEpoch)
                .append(", clusterState=").append(clusterState)
                .append(")");
            return bld.toString();

        }
    }

    private final FederationClusterStateRequestData data;

    FederationClusterStateRequest(FederationClusterStateRequestData data, short version) {
        super(ApiKeys.FEDERATION_CLUSTER_STATE, version);
        this.data = data;
    }

    @Override
    public FederationClusterStateResponse getErrorResponse(int throttleTimeMs, Throwable e) {
        FederationClusterStateResponseData responseData = new FederationClusterStateResponseData();
        Errors error = Errors.forException(e);
        responseData.setErrorCode(error.code());

        return new FederationClusterStateResponse(responseData, version());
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

    public int clusterState() {
        return data.clusterState();
    }


    @Override
    public FederationClusterStateRequestData data() {
        return data;
    }

    public static FederationClusterStateRequest parse(ByteBuffer buffer, short version) {
        return new FederationClusterStateRequest(new FederationClusterStateRequestData(new ByteBufferAccessor(buffer), version), version);
    }
}
