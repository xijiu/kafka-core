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

import kafka.server.{KafkaConfig, ReplicaManager}
import kafka.utils.Logging
import org.apache.kafka.common.record.{MemoryRecords, MutableRecordBatch, Record}
import org.apache.kafka.common.utils.Time
import org.apache.kafka.connect.mirror.Heartbeat

import scala.jdk.CollectionConverters.IterableHasAsScala


/**
 * 心跳topic的管理类，主要用来缓存每个集群的心跳连接情况
 */
object HeartBeatManager extends Logging {

  private val localHeartBeatTopicName = "heartbeats"
  private var remoteHeartBeatTopicName: String = null

  /** 本地集群上一次心跳的时间 */
  @volatile
  private var localLastHeartBeatTime :Long = -1L

  /** 远端集群上一次心跳的时间 */
  @volatile
  private var remoteLastHeartBeatTime :Long = -1L

  var config: KafkaConfig = null

  var replicaManager: ReplicaManager = null

  var time: Time = null

  def getLocalHeartBeatTopicName: String = {
    localHeartBeatTopicName
  }

  def getRemoteHeartBeatTopicName: String = {
    if (remoteHeartBeatTopicName == null) {
      synchronized {
        if (remoteHeartBeatTopicName == null) {
          remoteHeartBeatTopicName = config.federationRemoteClusterName + "." + localHeartBeatTopicName
        }
      }
    }

    remoteHeartBeatTopicName
  }

  def initialize(configVar: KafkaConfig,
                 replicaManagerVar: ReplicaManager,
                 timeVar: Time): Unit = {
    config = configVar
    replicaManager = replicaManagerVar
    time = timeVar
  }


  /**
   * 记录最新的心跳时间
   */
  def updateLocalLastHeartBeatTime(memRecords: MemoryRecords): Unit = {
    val timestamp = computeLastHeartBeatTime(memRecords)
    if (timestamp > 0) {
      localLastHeartBeatTime = timestamp
      if (localLastHeartBeatTime > 0) {
        println(s"for test ::: local Heartbeat is $timestamp")
      }
    }
  }

  def updateRemoteLastHeartBeatTime(memRecords: MemoryRecords): Unit = {
    val timestamp = computeLastHeartBeatTime(memRecords)
    if (timestamp > 0) {
      remoteLastHeartBeatTime = timestamp
      if (remoteLastHeartBeatTime > 0) {
        println(s"for test ::: remote Heartbeat is $timestamp")
      }
    }
  }

  private def computeLastHeartBeatTime(memRecords: MemoryRecords): Long = {
    if (memRecords != null) {
      var recordBatch: MutableRecordBatch = null
      memRecords.batches.forEach { batch =>
        recordBatch = batch
      }

      var lastRecord: Record = null
      for (record <- recordBatch.asScala) {
        require(record.hasKey, "mm2 heartbeat entry key should not be null")
        lastRecord = record
      }
      val heartBeat = Heartbeat.deserializeRecord(lastRecord.key(), lastRecord.value())
      heartBeat.timestamp()
    }

    -1
  }

  def getLocalLastHeartBeatTime(): Long = {
    localLastHeartBeatTime
  }

  def getRemoteLastHeartBeatTime(): Long = {
    remoteLastHeartBeatTime
  }

}
