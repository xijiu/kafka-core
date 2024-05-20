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

import kafka.coordinator.group.GroupMetadataManager
import kafka.utils.Logging
import org.apache.kafka.clients.consumer.internals.ConsumerProtocol
import org.apache.kafka.common.internals.Topic
import org.apache.kafka.common.record.MemoryRecords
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

  def getGroupMetadataTopicName: String = {
    groupMetadataTopicName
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
          println(s"for test ::: filterHeaderMsg headers ${headers.length}, headers(0).key() ${headers(0).key()}")
          if (headers != null && headers.length == 1 && headers(0).key().equals(rebalanceRequestKey)) {

            val groupId: String = GroupMetadataManager.readMessageKey(record.key()).key.toString

            val groupMetadata = GroupMetadataManager.readGroupMessageValue(groupId, record.value(), Time.SYSTEM)


            groupMetadata.allMemberMetadata.foreach(member => {
              val buffer = ByteBuffer.wrap(member.metadata("range"))
              ConsumerProtocol.deserializeVersion(buffer)
              val topics = ConsumerProtocol.deserializeSubscription(buffer, 0).topics
              println(s"for test ::: filterHeaderMsg filterHeaderMsg 111 clientId ${member.clientId}, topics $topics")
            })

            println(s"for test ::: filterHeaderMsg filterHeaderMsg 222, key ${headers(0).key()}, val ${ByteBuffer.wrap(headers(0).value()).getLong()}, group $groupId, topic is $topic, groupMetadata $groupMetadata")

          }
        }
      }
    }
  }
}
