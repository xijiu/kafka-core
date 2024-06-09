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
package kafka.mm2

import kafka.coordinator.group.{GroupCoordinator, GroupMetadataManager}
import kafka.server.KafkaConfig
import kafka.utils.{KafkaScheduler, Logging}
import org.apache.kafka.clients.consumer.internals.ConsumerProtocol
import org.apache.kafka.common.internals.Topic
import org.apache.kafka.common.record.{MemoryRecords, Record}
import org.apache.kafka.common.utils.Time

import java.nio.ByteBuffer
import scala.jdk.CollectionConverters.IterableHasAsScala


/**
 * rebalance相关业务
 */
object MM2RebalanceManager extends Logging {

  val waitFederationRebalanceTimeoutMs = 60 * 1000
  private val groupMetadataTopicName = Topic.GROUP_METADATA_TOPIC_NAME

  val rebalanceRequestKey = "FederationRebalanceRequest"
  val rebalanceResponseKey = "FederationRebalanceResponse"

  private val scheduler = new KafkaScheduler(threads = 1, threadNamePrefix = "mm2-rebalance-manager-")

  private var rebalanceAssignResultMap: Map[String, Array[Byte]] = Map.empty
  /** 正在发生 rebalance 的 groupId，发起方会将正在发生rebalance的group注册进来，等rebalance结束后，再将其注销
   *  如果某个group已经注销掉，也就是rebalance已经结束，那么后续如果再收到remote集群的response请求，将会直接丢弃*/
  private var rebalancingGroups: Set[String] = Set.empty

  def startup(): Unit = {
    scheduler.startup()
  }

  def shutdown(): Unit = {
    if (scheduler.isStarted)
      scheduler.shutdown()
  }

  def getGroupMetadataTopicName: String = {
    groupMetadataTopicName
  }

  def registerRebalancingGroup(group: String): Unit = {
    rebalancingGroups += group
  }

  def unregisterRebalancingGroup(group: String): Unit = {
    rebalancingGroups -= group

    def shouldKeep(groupIdAndTimestamp: String): Boolean = {
      val lastIndex = groupIdAndTimestamp.lastIndexOf('_')
      val groupId = if (lastIndex != -1) groupIdAndTimestamp.substring(0, lastIndex) else groupIdAndTimestamp
      !group.equals(groupId)
    }

    rebalanceAssignResultMap = rebalanceAssignResultMap.filter { case (key, _) =>
      shouldKeep(key)
    }
  }

  /**
   * 记录最新的心跳时间
   */
  def filterHeaderMsg(memRecords: MemoryRecords, topic: String): Unit = {
    if (!KafkaConfig.FederationOriginMode) {
      return
    }
    println(s"for test ::: filterHeaderMsg topic $topic, memRecords $memRecords")
    if (memRecords != null) {
      memRecords.batches.forEach { batch =>
        for (record <- batch.asScala) {
          val headers = record.headers()
          if (headers != null && headers.nonEmpty) {
            val command = headers(0).key()
            println(s"for test ::: filterHeaderMsg headers ${headers.length}, headers(0).key() ${command}")
            if (command.equals(rebalanceRequestKey)) {
              operateRebalanceRequestMsg(record)
            } else if (command.equals(rebalanceResponseKey)) {
              operateRebalanceResponseMsg(record)
            }
          }
        }
      }
    }
  }

  private def operateRebalanceRequestMsg(record: Record): Unit = {
    val headers = record.headers()
    val timestamp = ByteBuffer.wrap(headers(0).value()).getLong()

    val groupId: String = GroupMetadataManager.readMessageKey(record.key()).key.toString
    val groupMetadata = GroupMetadataManager.readGroupMessageValue(groupId, record.value(), Time.SYSTEM)
    val allMembers = groupMetadata.allMemberMetadata
    info(s"receive remote cluster federation rebalance request, group $groupId, remote cluster members $allMembers")
    val now = System.currentTimeMillis()
    if (now - timestamp > waitFederationRebalanceTimeoutMs) {
      info(s"receive remote cluster federation rebalance request, but request time is expired, " +
        s"groupMetadata $groupMetadata, current time $now, request born time $timestamp, " +
        s"${now - timestamp}ms has passed")
      return
    }

    var rebalanceMemberMap: Map[String, Set[String]] = Map.empty
    if (allMembers == null || allMembers.isEmpty) {
      info(s"filter header msg, empty member, groupId $groupId, timestamp $timestamp")
    } else {
      allMembers.foreach(member => {
        val buffer = ByteBuffer.wrap(member.metadata("range"))
        ConsumerProtocol.deserializeVersion(buffer)
        val topics = ConsumerProtocol.deserializeSubscription(buffer, 0).topics

        if (rebalanceMemberMap.contains(member.memberId)) {
          val newSet = rebalanceMemberMap(member.memberId) ++ topics.asScala.toSet
          rebalanceMemberMap += member.memberId -> newSet
        } else {
          rebalanceMemberMap += member.memberId -> topics.asScala.toSet
        }
      })
      info(s"filter header msg, curr rebalance member map content $rebalanceMemberMap")
    }

    // 异步调用rebalance
    scheduler.schedule("federation_rebalance", () => {
      val coordinator = GroupCoordinator.singleGroupCoordinator
      val currGroupMetadata = coordinator.groupManager.getOrMaybeCreateGroup(groupId, createIfNotExist = true).get
      currGroupMetadata.setRemoteClusterRebalanceMemberMap(rebalanceMemberMap)
      coordinator.maybePrepareRebalance(currGroupMetadata, "federation rebalance", groupId + "_" + timestamp)
      info(s"prepare ack rebalance request, group $groupId")
    })
  }

  private def operateRebalanceResponseMsg(record: Record): Unit = {
    // 响应的header的内容是这样分布的
    // ---------------------------------------------------------------------
    // |           |             key             |          value         |
    // ---------------------------------------------------------------------
    // | header[0] | FederationRebalanceResponse | 二进制的rebalance制定方案 |
    // ---------------------------------------------------------------------
    // | header[1] | groupId_timestamp           |          empty          |
    // ---------------------------------------------------------------------
    val headers = record.headers()
    val groupIdAndTimestamp = headers(1).key()
    val lastIndex = groupIdAndTimestamp.lastIndexOf('_')
    val groupId = if (lastIndex != -1) groupIdAndTimestamp.substring(0, lastIndex) else groupIdAndTimestamp
    if (rebalancingGroups.contains(groupId)) {
      println(s"for test ::: operateRebalanceResponseMsg 22 groupAndTimestamp ${headers(1).key()}")
      rebalanceAssignResultMap += headers(1).key() -> headers(0).value()
    } else {
      info(s"receive groupIdAndTimestamp $groupIdAndTimestamp, but the group rebalance has finished")
    }
  }

  def tryReadAndRemoveRebalanceAssign(groupAndTimestamp: String): Array[Byte] = {
    if (rebalanceAssignResultMap.contains(groupAndTimestamp)) {
      val result = rebalanceAssignResultMap.get(groupAndTimestamp)
      rebalanceAssignResultMap -= groupAndTimestamp
      result.get
    } else {
      null
    }
  }
}
