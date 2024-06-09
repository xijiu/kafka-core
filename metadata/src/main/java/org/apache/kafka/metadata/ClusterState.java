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

package org.apache.kafka.metadata;

/**
 * 集群状态，主要是在联邦模式下，标记集群state
 */
public enum ClusterState {
    /** 集群刚启动时，集群的默认状态 */
    INIT(0),

    /** 标准独立运行模式，也不会与其他集群组成联邦状态 */
    STAND_ALONE(1),

    /** 联邦初始化模式，存在周期比较短，这个时候的集群刚刚初始化，并没有与另外一个集群建联 */
    FEDERATION_INIT(2),

    /** 联邦单机状态，当前集群感知不到对端集群的心跳，将以独立集群的模式运行 */
    FEDERATION_ALONE(3),

    /** 联邦建联状态，处于这个状态下，集群会将control消息返回给consumer，直至位移前进至目标位置 */
    FEDERATION_CONNECTING(4),

    /** 联邦稳定状态，在双活的case中，大部分时间，两个集群应该都处于这个状态，这个时候MM2正常工作 */
    FEDERATION_STABLE(5),

//    /** 从STABLE状态切换至DISASTER时，中间需要有个过度状态，用来帮助本地 group rebalance */
//    FEDERATION_PREPARE_DISASTER(6),

    /** 联邦灾备状态，即某个集群发生了灾难，导致无法建联 */
    FEDERATION_DISASTER(7);


    public final int value;

    ClusterState(int value) {
        this.value = value;
    }

    public static ClusterState fromValue(int value) {
        ClusterState[] values = ClusterState.values();
        for (ClusterState clusterState : values) {
            if (clusterState.value == value) {
                return clusterState;
            }
        }
        throw new IllegalStateException("illegal state " + value);
    }

}
