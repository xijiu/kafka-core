/**
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package kafka.controller

import kafka.mm2.HeartBeatManager
import kafka.server.KafkaConfig
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.requests.{AbstractResponse, FederationHeartbeatRequest, FederationHeartbeatResponse}
import org.apache.kafka.controller.ClusterStateManager
import org.apache.kafka.metadata.ClusterState

import scala.collection.{Map, Set}

/**
 * 管理集群之间的心跳控制器，如果心跳超时的话，将会改变集群状态
 */
class FederationHeartbeatManager(config: KafkaConfig,
                                 controllerChannelManager: ControllerChannelManager,
                                 controllerContext: ControllerContext,
                                 brokerRequestBatch: ControllerBrokerRequestBatch) {

  /* 本地heartbeats的最近一次的心跳时间 */
  @volatile
  private var localLastHeartbeatTime: Long = -1

  /* 远端heartbeats的最近一次的心跳时间 */
  @volatile
  private var remoteLastHeartbeatTime: Long = -1

  private val federationTimeoutMs = 30 * 1000



  def collectAndMarkClusterState(partitionLeadershipMap :Map[TopicPartition, LeaderIsrAndControllerEpoch], brokerIds :Set[Int]): Unit = {
    if (!config.federationMode) {
      return
    }

    // 收集两个集群的心跳数据
    collectHeartbeat(partitionLeadershipMap)
    // 修改集群状态
    maybeChangeClusterState()
  }

  /**
   * 可能会更新集群状态
   */
  private def maybeChangeClusterState(): Unit = {
    val currState = ClusterStateManager.currentState()
    val connected = isFederationConnected

    if (connected) {
      currState match {
        case ClusterState.FEDERATION_INIT | ClusterState.FEDERATION_DISASTER =>
          changeClusterState(ClusterState.FEDERATION_STABLE)
      }
    } else {
      currState match {
        case ClusterState.FEDERATION_INIT =>
        case ClusterState.FEDERATION_DISASTER =>
        case ClusterState.FEDERATION_STABLE =>
          changeClusterState(ClusterState.FEDERATION_DISASTER)
      }
    }
  }

  private def changeClusterState(targetClusterState: ClusterState): Unit = {
    val result = ClusterStateManager.changeClusterState(targetClusterState, controllerContext.epoch)
    if (result) {
      syncClusterStateToBrokers()
    }
  }

  private def syncClusterStateToBrokers(): Unit = {
    brokerRequestBatch.sendClusterStateRequests(controllerContext.epoch)
  }

  private def isFederationConnected: Boolean = {
    if (localLastHeartbeatTime > 0 && remoteLastHeartbeatTime > 0) {
      val now = System.currentTimeMillis()
      val localDiff = now - localLastHeartbeatTime
      val remoteDiff = now - remoteLastHeartbeatTime
      return localDiff >= 0 && localDiff <= federationTimeoutMs && remoteDiff >= 0 && remoteDiff <= federationTimeoutMs
    }

    false
  }

  /**
   * 收集心跳
   */
  private def collectHeartbeat(partitionLeadershipMap :Map[TopicPartition, LeaderIsrAndControllerEpoch]): Unit = {
    var localHeartLeaderAndIsr :LeaderIsrAndControllerEpoch = null
    var remoteHeartLeaderAndIsr :LeaderIsrAndControllerEpoch = null
    partitionLeadershipMap.foreach { case (topicPartition, leaderIsrAndControllerEpoch) =>
      if (topicPartition.topic().equals(HeartBeatManager.getLocalHeartBeatTopicName())) {
        localHeartLeaderAndIsr = leaderIsrAndControllerEpoch
      } else if (topicPartition.topic().equals(HeartBeatManager.getRemoteHeartBeatTopicName())) {
        remoteHeartLeaderAndIsr = leaderIsrAndControllerEpoch
      }
    }

    if (localHeartLeaderAndIsr != null) {
      val brokerId = localHeartLeaderAndIsr.leaderAndIsr.leader
      val leaderAndIsrRequestBuilder = new FederationHeartbeatRequest.Builder(5, 0, 0, 0, 1)
      controllerChannelManager.sendRequest(brokerId, leaderAndIsrRequestBuilder, (r: AbstractResponse) => {
        val federationHeartbeatResponse = r.asInstanceOf[FederationHeartbeatResponse]
        val lastTimestamp = federationHeartbeatResponse.data().heartbeatTimestampMs()
        if (lastTimestamp > 0) {
          localLastHeartbeatTime = lastTimestamp
          println(s"for test ::: local lastHeartbeatTime is $localLastHeartbeatTime")
        }
      })
    }

    if (remoteHeartLeaderAndIsr != null) {
      val brokerId = remoteHeartLeaderAndIsr.leaderAndIsr.leader
      val leaderAndIsrRequestBuilder = new FederationHeartbeatRequest.Builder(5, 0, 0, 0, 2)
      controllerChannelManager.sendRequest(brokerId, leaderAndIsrRequestBuilder, (r: AbstractResponse) => {
        val federationHeartbeatResponse = r.asInstanceOf[FederationHeartbeatResponse]
        val lastTimestamp = federationHeartbeatResponse.data().heartbeatTimestampMs()
        if (lastTimestamp > 0) {
          remoteLastHeartbeatTime = lastTimestamp
          println(s"for test ::: remote remoteHeartbeatTime is $remoteLastHeartbeatTime")
        }
      })
    }
  }

}
