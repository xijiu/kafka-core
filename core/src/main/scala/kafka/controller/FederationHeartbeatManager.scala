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
import kafka.server.{ConfigEntityName, ConfigType, KafkaConfig}
import kafka.utils.Logging
import kafka.zk.AdminZkClient
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.requests.{AbstractResponse, FederationHeartbeatRequest, FederationHeartbeatResponse}
import org.apache.kafka.controller.ClusterStateManager
import org.apache.kafka.metadata.ClusterState

import java.util.Properties
import scala.collection.Map

/**
 * 管理集群之间的心跳控制器，如果心跳超时的话，将会改变集群状态
 */
class FederationHeartbeatManager(config: KafkaConfig,
                                 controllerChannelManager: ControllerChannelManager,
                                 controllerContext: ControllerContext,
                                 brokerRequestBatch: ControllerBrokerRequestBatch,
                                 adminZkClient: AdminZkClient) extends Logging {

  /* 本地heartbeats的最近一次的心跳时间 */
  @volatile
  private var localLastHeartbeatTime: Long = -1

  /* 远端heartbeats的最近一次的心跳时间 */
  @volatile
  private var remoteLastHeartbeatTime: Long = -1

  private val federationTimeoutMs = 10 * 1000

//  @volatile
//  private var isMM2SyncOffsetOver = false

  private var federationInitTimestamp: Long = -1L

  /** 当前集群，在变成Connecting之前是什么状态 */
  private var controllerBeforeConnectingClusterState: ClusterState = null
  private var controllerClusterState = ClusterState.FEDERATION_INIT

  def initClusterStateOnControllerFailover(): Unit = {
    val currState = ClusterStateManager.currentState()
    if (currState == ClusterState.FEDERATION_INIT) {
      val properties = adminZkClient.fetchEntityConfig(ConfigType.Broker, ConfigEntityName.Default)
      val zkClusterState = properties.getProperty(KafkaConfig.FederationClusterState)
      info(s"init cluster state: $zkClusterState")
      if (zkClusterState != null && zkClusterState.nonEmpty) {
        if (zkClusterState == ClusterState.FEDERATION_DISASTER.value.toString) {
          changeClusterState(ClusterState.FEDERATION_DISASTER)
        }
      }
    }
  }

  def collectAndMarkClusterState(partitionLeadershipMap :Map[TopicPartition, LeaderIsrAndControllerEpoch]): Unit = {
    if (!config.federationMode) {
      return
    }

//    // 尝试将connecting状态转换为disaster
//    tryMakeClusterToDisaster()
    // 尝试将connecting状态转换为stable
    tryMakeClusterToStable()
    // 收集两个集群的心跳数据
    collectHeartbeat(partitionLeadershipMap)
    // 修改集群状态
    maybeModifyClusterStateWhenHeartbeatChanged()
    // 将集群状态同步给全量broker
    syncClusterStateToBrokers()
  }

//  /**
//   * 尝试将集群状态从FEDERATION_PREPARE_DISASTER转换为FEDERATION_DISASTER
//   */
//  private def tryMakeClusterToDisaster(): Unit = {
//    if (controllerClusterState != ClusterState.FEDERATION_PREPARE_DISASTER) {
//      return
//    }
//    if (isMM2SyncOffsetOver) {
//      changeClusterState(ClusterState.FEDERATION_DISASTER)
//    } else {
//      brokerRequestBatch.querySyncOffsetStateRequests(controllerContext.epoch, this)
//    }
//  }

  /**
   * 尝试将connecting状态转换为stable状态
   */
  private def tryMakeClusterToStable(): Unit = {
    if (controllerClusterState != ClusterState.FEDERATION_CONNECTING) {
      return
    }

    changeClusterState(ClusterState.FEDERATION_STABLE)

    // 下面的逻辑应该是用不到了
//    if (isMM2SyncOffsetOver) {
//      changeClusterState(ClusterState.FEDERATION_STABLE)
//    } else {
//      brokerRequestBatch.querySyncOffsetStateRequests(controllerContext.epoch, this)
//    }
  }

  def markMM2SyncOffsetOver(): Unit = {
//    isMM2SyncOffsetOver = true
  }

  /**
   * 可能会更新集群状态
   */
  private def maybeModifyClusterStateWhenHeartbeatChanged(): Unit = {
    val currState = controllerClusterState
    val connected = isFederationConnected
    if (currState == ClusterState.FEDERATION_INIT && federationInitTimestamp == -1L) {
      federationInitTimestamp = System.currentTimeMillis()
    }

    if (connected) {
      currState match {
        case ClusterState.FEDERATION_INIT | ClusterState.FEDERATION_ALONE | ClusterState.FEDERATION_DISASTER =>
          changeClusterState(ClusterState.FEDERATION_CONNECTING)
        case _ =>
      }
    } else {
      currState match {
        case ClusterState.FEDERATION_CONNECTING =>
          if (controllerBeforeConnectingClusterState == ClusterState.FEDERATION_DISASTER) {
            changeClusterState(ClusterState.FEDERATION_DISASTER)
          } else {
            changeClusterState(ClusterState.FEDERATION_ALONE)
          }
        case ClusterState.FEDERATION_STABLE =>
          changeClusterState(ClusterState.FEDERATION_DISASTER)
        case ClusterState.FEDERATION_INIT =>
          if (System.currentTimeMillis() - federationInitTimestamp > 30 * 1000) {
            changeClusterState(ClusterState.FEDERATION_ALONE)
          }
        case _ =>
      }
    }
  }

  private def changeClusterState(targetClusterState: ClusterState): Unit = {
    val oldState = controllerClusterState
    val newState = targetClusterState
    if (oldState != newState) {
      val configs: Properties = new Properties()
      configs.put(KafkaConfig.FederationClusterState, newState.value.toString)
      adminZkClient.changeBrokerConfig(Option.empty, configs)
      if (newState == ClusterState.FEDERATION_CONNECTING
        && (oldState == ClusterState.FEDERATION_ALONE || oldState == ClusterState.FEDERATION_DISASTER)) {
        controllerBeforeConnectingClusterState = oldState
      }
    }

    controllerClusterState = targetClusterState

  }

  private def syncClusterStateToBrokers(): Unit = {
    brokerRequestBatch.syncClusterStateRequests(controllerContext.epoch, controllerClusterState)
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
      if (topicPartition.topic().equals(HeartBeatManager.getLocalHeartBeatTopicName)) {
        localHeartLeaderAndIsr = leaderIsrAndControllerEpoch
      } else if (topicPartition.topic().equals(HeartBeatManager.getRemoteHeartBeatTopicName)) {
        remoteHeartLeaderAndIsr = leaderIsrAndControllerEpoch
      }
    }

    if (localHeartLeaderAndIsr != null) {
      val brokerId = localHeartLeaderAndIsr.leaderAndIsr.leader
      val leaderAndIsrRequestBuilder = new FederationHeartbeatRequest.Builder(1, 0, 0, 0, 1)
      controllerChannelManager.sendRequest(brokerId, leaderAndIsrRequestBuilder, (r: AbstractResponse) => {
        val federationHeartbeatResponse = r.asInstanceOf[FederationHeartbeatResponse]
        val lastTimestamp = federationHeartbeatResponse.data().heartbeatTimestampMs()
        if (lastTimestamp > 0) {
          localLastHeartbeatTime = lastTimestamp
        }

        info(s"collect heartbeat, local  lastHeartbeatTime is $localLastHeartbeatTime, currState ${controllerClusterState}")
        println(s"collect heartbeat, local  lastHeartbeatTime is $localLastHeartbeatTime, currState ${controllerClusterState}")
      })
    }

    if (remoteHeartLeaderAndIsr != null) {
      val brokerId = remoteHeartLeaderAndIsr.leaderAndIsr.leader
      val leaderAndIsrRequestBuilder = new FederationHeartbeatRequest.Builder(1, 0, 0, 0, 2)
      controllerChannelManager.sendRequest(brokerId, leaderAndIsrRequestBuilder, (r: AbstractResponse) => {
        val federationHeartbeatResponse = r.asInstanceOf[FederationHeartbeatResponse]
        val lastTimestamp = federationHeartbeatResponse.data().heartbeatTimestampMs()
        if (lastTimestamp > 0) {
          remoteLastHeartbeatTime = lastTimestamp
        }
        info(s"collect heartbeat, remote lastHeartbeatTime is $remoteLastHeartbeatTime")
        println(s"collect heartbeat, remote lastHeartbeatTime is $remoteLastHeartbeatTime")
      })
    }
  }

}
