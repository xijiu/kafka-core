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

import kafka.mm2.MM2OffsetMappingManager
import kafka.server.KafkaConfig
import kafka.utils.Logging
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.message.{FederationGroupOffsetRequestData, FederationGroupOffsetResponseData}
import org.apache.kafka.common.requests.{AbstractResponse, FederationGroupOffsetRequest, FederationGroupOffsetResponse}

import java.util
import java.util.stream.Collectors
import scala.collection.Map

object FederationGroupOffsetManager {
  @volatile
  var groupOffsetList: util.List[FederationGroupOffsetRequestData.GroupOffsetRequest] = null
}

/**
 * 管理集群之间的心跳控制器，如果心跳超时的话，将会改变集群状态
 */
class FederationGroupOffsetManager(config: KafkaConfig,
                                   controllerChannelManager: ControllerChannelManager,
                                   controllerContext: ControllerContext,
                                   brokerRequestBatch: ControllerBrokerRequestBatch) extends Logging {

  def collectAndMarkClusterState(partitionLeadershipMap :Map[TopicPartition, LeaderIsrAndControllerEpoch]): Unit = {
    if (!config.federationMode) {
      return
    }

    // 收集group与offset的映射关系
    collectGroupOffsets(partitionLeadershipMap)
  }

  /**
   * 收集group offset
   */
  private def collectGroupOffsets(partitionLeadershipMap :Map[TopicPartition, LeaderIsrAndControllerEpoch]): Unit = {
    var groupOffsetLeaderAndIsr :LeaderIsrAndControllerEpoch = null
    partitionLeadershipMap.foreach { case (topicPartition, leaderIsrAndControllerEpoch) =>
      if (topicPartition.topic().equals(MM2OffsetMappingManager.getMappingTopicName)) {
        groupOffsetLeaderAndIsr = leaderIsrAndControllerEpoch
      }
    }

    if (groupOffsetLeaderAndIsr != null) {
      val brokerId = groupOffsetLeaderAndIsr.leaderAndIsr.leader
      val groupOffsetRequestBuilder = new FederationGroupOffsetRequest.Builder(1, 0, 0, 0, 1, null)
      controllerChannelManager.sendRequest(brokerId, groupOffsetRequestBuilder, (r: AbstractResponse) => {
        val federationGroupOffsetResponse = r.asInstanceOf[FederationGroupOffsetResponse]
        val groupOffsetList = federationGroupOffsetResponse.data().groupOffsets()
        syncGroupOffsetsToAllBrokers(groupOffsetList)
      })
    }
  }

  /**
   * 将最新的group offset通知给所有broker
   */
  private def syncGroupOffsetsToAllBrokers(groupOffsets: util.List[FederationGroupOffsetResponseData.GroupOffset]): Unit = {
    if (groupOffsets == null || groupOffsets.size() == 0) {
      return
    }
    val groupOffsetRequests: util.List[FederationGroupOffsetRequestData.GroupOffsetRequest] = groupOffsets.stream().map(groupOffset => {
      val groupOffsetRequest = new FederationGroupOffsetRequestData.GroupOffsetRequest()
      groupOffsetRequest.setGroup(groupOffset.group())
      groupOffsetRequest.setTopic(groupOffset.topic())
      groupOffsetRequest.setPartition(groupOffset.partition())
      groupOffsetRequest.setUpstreamOffset(groupOffset.upstreamOffset())
      groupOffsetRequest.setDownstreamOffset(groupOffset.downstreamOffset())
      groupOffsetRequest
    }).collect(Collectors.toList())

    logger.info(s"syncGroupOffsetsToAllBrokers notify all brokers group offset are $groupOffsetRequests")
    println(s"syncGroupOffsetsToAllBrokers notify all brokers group offset are $groupOffsetRequests")
    FederationGroupOffsetManager.groupOffsetList = groupOffsetRequests
    brokerRequestBatch.syncGroupOffsetsToAllBrokers(controllerContext.epoch)
  }

}
