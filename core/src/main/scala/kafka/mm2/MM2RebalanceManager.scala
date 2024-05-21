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

  private val groupMetadataTopicName = Topic.GROUP_METADATA_TOPIC_NAME

  val rebalanceRequestKey = "FederationRebalanceRequest"
  val rebalanceResponseKey = "FederationRebalanceResponse"

  private val scheduler = new KafkaScheduler(threads = 1, threadNamePrefix = "mm2-rebalance-manager-")

  private var rebalanceMap: Map[String, Map[String, Set[String]]] = Map.empty
  private var rebalanceAssignResultMap: Map[String, Array[Byte]] = Map.empty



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

  def getRemoteClusterMemberInfo(key: String): Option[Map[String, Set[String]]] = {
    rebalanceMap.get(key)
  }

  /**
   * 记录最新的心跳时间
   */
  def filterHeaderMsg(memRecords: MemoryRecords, topic: String): Unit = {
    println(s"for test ::: filterHeaderMsg topic $topic, memRecords $memRecords")
    if (memRecords != null) {
      memRecords.batches.forEach { batch =>
        for (record <- batch.asScala) {
          val headers = record.headers()
          if (headers != null && headers.length == 1) {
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

    if (allMembers == null || allMembers.isEmpty) {
      rebalanceMap += ((groupId + "_" + timestamp) -> Map.empty)
      println(s"for test ::: filterHeaderMsg filterHeaderMsg empty member, groupId $groupId, timestamp $timestamp")
    } else {
      allMembers.foreach(member => {
        val buffer = ByteBuffer.wrap(member.metadata("range"))
        ConsumerProtocol.deserializeVersion(buffer)
        val topics = ConsumerProtocol.deserializeSubscription(buffer, 0).topics
        rebalanceMap += ((groupId + "_" + timestamp) -> Map(member.memberId -> topics.asScala.toSet))
        println(s"for test ::: filterHeaderMsg filterHeaderMsg 222 clientId ${member.clientId}, topics $topics")
      })
    }


    // 异步调用rebalance
    scheduler.schedule("federation_rebalance", () => {
      val coordinator = GroupCoordinator.singleGroupCoordinator
      val currGroupMetadata = coordinator.groupManager.getOrMaybeCreateGroup(groupId, createIfNotExist = true).get
      coordinator.maybePrepareRebalance(currGroupMetadata, "federation rebalance", groupId + "_" + timestamp)
      println(s"for test ::: prepare rebalance group $groupId")
    })
  }

  private def operateRebalanceResponseMsg(record: Record): Unit = {
    println(s"for test ::: operateRebalanceResponseMsg 11")
    val headers = record.headers()
    val groupId: String = GroupMetadataManager.readMessageKey(record.key()).key.toString
    println(s"for test ::: operateRebalanceResponseMsg 22 groupId $groupId")
    rebalanceAssignResultMap += groupId -> headers(0).value()
  }

  def tryReadRebalanceAssign(group: String): Array[Byte] = {
    if (rebalanceAssignResultMap.contains(group)) {
      val result = rebalanceAssignResultMap.get(group)
      rebalanceAssignResultMap -= group
      result.get
    } else {
      null
    }
  }
}
