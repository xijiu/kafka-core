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
package org.apache.kafka.controller;

import org.apache.kafka.common.utils.LogContext;
import org.apache.kafka.metadata.ClusterState;
import org.slf4j.Logger;

import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import static org.apache.kafka.metadata.ClusterState.FEDERATION_ALONE;
import static org.apache.kafka.metadata.ClusterState.FEDERATION_CONNECTING;
import static org.apache.kafka.metadata.ClusterState.INIT;
import static org.apache.kafka.metadata.ClusterState.STAND_ALONE;
import static org.apache.kafka.metadata.ClusterState.FEDERATION_INIT;
import static org.apache.kafka.metadata.ClusterState.FEDERATION_STABLE;
import static org.apache.kafka.metadata.ClusterState.FEDERATION_DISASTER;

/**
 * 集群状态管理器
 */
public class ClusterStateManager {
    private static final LogContext LOG_CONTEXT = new LogContext(String.format("[Controller %d] ", 1));
    private static final Logger log = LOG_CONTEXT.logger(ClusterStateManager.class);
    private static volatile ClusterState currentClusterState = INIT;
    private static final Map<ClusterState, Set<ClusterState>> NEXT_STATE_MAP = new HashMap<>();
    private static int controllerEpoch = -1;
    private static volatile long lastStateChangeTime = System.currentTimeMillis();

    static {
        NEXT_STATE_MAP.put(INIT, toSet(STAND_ALONE, FEDERATION_INIT));
        NEXT_STATE_MAP.put(STAND_ALONE, toSet());
        NEXT_STATE_MAP.put(FEDERATION_INIT, toSet(FEDERATION_CONNECTING, FEDERATION_ALONE, FEDERATION_DISASTER));
        NEXT_STATE_MAP.put(FEDERATION_ALONE, toSet(FEDERATION_CONNECTING));
        NEXT_STATE_MAP.put(FEDERATION_CONNECTING, toSet(FEDERATION_ALONE, FEDERATION_STABLE));
        NEXT_STATE_MAP.put(FEDERATION_STABLE, toSet(FEDERATION_DISASTER));
        NEXT_STATE_MAP.put(FEDERATION_DISASTER, toSet(FEDERATION_CONNECTING));
    }

    public static Set<ClusterState> toSet(ClusterState... arr) {
        return new HashSet<>(Arrays.asList(arr));
    }

    public static void initClusterState(boolean federationMode) {
        if (currentClusterState != INIT) {
            return;
        }

        ClusterState targetClusterState = federationMode ? FEDERATION_INIT : STAND_ALONE;
        changeClusterState(targetClusterState, -1, null);
    }


    public synchronized static boolean changeClusterState(ClusterState targetClusterState, int newControllerEpoch) {
        return changeClusterState(targetClusterState, newControllerEpoch, null);
    }

    /**
     * 修改集群状态
     *
     * @param targetClusterState    目标集群状态
     * @return  是否修改了当前集群状态标识
     */
    public synchronized static boolean changeClusterState(ClusterState targetClusterState, int newControllerEpoch,
                                                          ClusterStateChangeListener changeListener) {
        return changeClusterState(targetClusterState, newControllerEpoch, changeListener, false);
    }

    public synchronized static boolean changeClusterState(ClusterState targetClusterState, int newControllerEpoch,
                                                          ClusterStateChangeListener changeListener, boolean force) {
        if (newControllerEpoch < controllerEpoch) {
            return false;
        }
        controllerEpoch = newControllerEpoch;
        if (targetClusterState == currentClusterState) {
            if (changeListener != null) {
                changeListener.afterStateChangeForceExecute(targetClusterState, targetClusterState);
            }
            return false;
        }
        Set<ClusterState> nextClusterStates = NEXT_STATE_MAP.get(currentClusterState);
        if (nextClusterStates.contains(targetClusterState) || force) {
            ClusterState oldClusterState = currentClusterState;
            if (changeListener != null) {
                changeListener.beforeStateChange(oldClusterState, targetClusterState);
            }
            currentClusterState = targetClusterState;
            if (changeListener != null) {
                changeListener.afterStateChange(oldClusterState, targetClusterState);
                changeListener.afterStateChangeForceExecute(targetClusterState, targetClusterState);
            }
            long now = System.currentTimeMillis();
            long cost = now - lastStateChangeTime;
            lastStateChangeTime = now;

            log.info("cluster state changed, from {} to {}, original state lasted for {}s",
                    oldClusterState, targetClusterState, cost / 1000);
            return true;
        } else {
            return false;
        }
    }

    public static ClusterState currentState() {
        return currentClusterState;
    }

    public static boolean isStableState() {
        return currentClusterState == FEDERATION_STABLE;
    }

    public static boolean isDisasterState() {
        return currentClusterState == FEDERATION_DISASTER;
    }


    public interface ClusterStateChangeListener {
        default void beforeStateChange(ClusterState oldState, ClusterState newState) {}
        void afterStateChange(ClusterState oldState, ClusterState newState);
        default void afterStateChangeForceExecute(ClusterState oldState, ClusterState newState) {}
    }

}
