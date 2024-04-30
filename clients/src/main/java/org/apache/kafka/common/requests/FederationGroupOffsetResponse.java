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

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.message.FederationGroupOffsetResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.Errors;

import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class FederationGroupOffsetResponse extends AbstractResponse {

    public static class Offsets {
        private final long upstreamOffset;
        private final long downstreamOffset;

        public Offsets(long upstreamOffset, long downstreamOffset) {
            this.upstreamOffset = upstreamOffset;
            this.downstreamOffset = downstreamOffset;
        }

        public long getUpstreamOffset() {
            return upstreamOffset;
        }

        public long getDownstreamOffset() {
            return downstreamOffset;
        }
    }

    private final FederationGroupOffsetResponseData data;
    private short version;
    private final Map<String, Map<TopicPartition, Offsets>> groupOffsetMap;

    public FederationGroupOffsetResponse(FederationGroupOffsetResponseData data, short version) {
        super(ApiKeys.FEDERATION_GROUP_OFFSET);
        this.data = data;
        this.version = version;
        List<FederationGroupOffsetResponseData.GroupOffset> groupOffsets = data.groupOffsets();
        groupOffsetMap = groupOffsets.stream()
                .collect(Collectors.groupingBy(
                        FederationGroupOffsetResponseData.GroupOffset::group,
                        Collectors.toMap(
                                go -> new TopicPartition(go.topic(), go.partition()),
                                go -> new Offsets(go.upstreamOffset(), go.downstreamOffset()))
                ));
    }

    public Errors error() {
        return Errors.forCode(data.errorCode());
    }

    @Override
    public Map<Errors, Integer> errorCounts() {
        Map<Errors, Integer> errors = new HashMap<>();
        updateErrorCounts(errors, Errors.NONE);
        return errors;
    }

    @Override
    public int throttleTimeMs() {
        return DEFAULT_THROTTLE_TIME;
    }

    public static FederationGroupOffsetResponse parse(ByteBuffer buffer, short version) {
        return new FederationGroupOffsetResponse(new FederationGroupOffsetResponseData(new ByteBufferAccessor(buffer), version), version);
    }

    @Override
    public FederationGroupOffsetResponseData data() {
        return data;
    }

    public Map<String, Map<TopicPartition, Offsets>> groupOffsetMap() {
        return groupOffsetMap;
    }

    @Override
    public String toString() {
        return data.toString();
    }

}
