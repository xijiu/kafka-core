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

import kafka.server.{FetchLogEnd, KafkaConfig, ReplicaManager}
import kafka.utils.{KafkaScheduler, Logging}
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.message.{FederationGroupOffsetRequestData, FederationGroupOffsetResponseData}
import org.apache.kafka.common.record.{FileRecords, MemoryRecords}
import org.apache.kafka.common.utils.Time
import org.apache.kafka.connect.mirror.Checkpoint

import java.nio.ByteBuffer
import java.util
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import scala.collection.mutable
import scala.jdk.CollectionConverters.IterableHasAsScala


/**
 * 位点映射topic：xxx.checkpoints.internal的管理维护类，主要用来查询某个group在local及remote的映射关系
 * MM2只会保证将数据从source传输给target
 */
object MM2OffsetMappingManager extends Logging {

  private val TOPIC_SUFFIX = ".checkpoints.internal"

  @volatile
  private var controllerEpoch: Int = -1

  @volatile
  private var controllerOffsetMap: mutable.Map[String, mutable.Map[TopicPartition, Offsets]] = mutable.Map()

  @volatile
  private var mappingTopicName :Option[String] = None

  /** single-thread scheduler to handle local and remote offset cache loading and unloading */
  private val scheduler = new KafkaScheduler(threads = 1, threadNamePrefix = "mm2-offset-mapping-manager-")

  private val shuttingDown = new AtomicBoolean(false)

  /** Track the epoch in which we (un)loaded group state to detect racing LeaderAndIsr requests */
  private val epochForPartitionId = new ConcurrentHashMap[Int, java.lang.Integer]()

  /** 存储了offset相对位移的map，<GroupId, ConcurrentHashMap> */
  private val offsetMappingMap = new ConcurrentHashMap[String, ConcurrentHashMap[TopicPartition, Checkpoint]]

  var config: KafkaConfig = null

  var replicaManager: ReplicaManager = null

  var time: Time = null

  private class Offsets(val upstreamOffset: Long,
                        val downstreamOffset: Long) {}

  def syncControllerGroupOffset(groupOffsetRequests: util.List[FederationGroupOffsetRequestData.GroupOffsetRequest],
                                newControllerEpoch: Int): Unit = synchronized {
    if (newControllerEpoch < controllerEpoch) {
      return
    }
    val resultMap = mutable.Map.newBuilder[String, mutable.Map[TopicPartition, Offsets]]
    groupOffsetRequests.asScala.toList
      .flatMap { request =>
        val group = request.group
        val topicPartition = new TopicPartition(request.topic, request.partition)
        val offsets = new Offsets(request.upstreamOffset, request.downstreamOffset)
        Seq((group, (topicPartition, offsets)))}
      .groupMap(_._1)(_._2)
      .view
      .mapValues(_.toMap)
      .foreach { case (group, offsetsMap) =>
        resultMap += (group -> mutable.Map.from(offsetsMap))
      }
    controllerOffsetMap = resultMap.result()
    controllerEpoch = newControllerEpoch
    logger.trace(s"current broker receive controller GroupOffset $controllerOffsetMap")
  }

  /**
   * 用来判断controller是否将元数据同步给了当前的broker
   */
  def isControllerSyncGroupOffset(): Boolean = {
    controllerEpoch >= 0
  }

  def initialize(configVar: KafkaConfig,
                 replicaManagerVar: ReplicaManager,
                 timeVar: Time): Unit = {
    config = configVar
    replicaManager = replicaManagerVar
    time = timeVar
  }

  def startup(): Unit = {
    scheduler.startup()
  }

  def getMappingTopicName: String = {
    if (mappingTopicName.isEmpty) {
      synchronized {
        if (mappingTopicName.isEmpty) {
          mappingTopicName = Some(config.federationRemoteClusterName + TOPIC_SUFFIX)
        }
      }
    }
    mappingTopicName.get
  }


  def queryLocalCommitOffset(groupId: String, topicPartition: TopicPartition): Long = {
    val topicPartitionMapOption = controllerOffsetMap.get(groupId)
    if (topicPartitionMapOption != null) {
      val topicPartitionMap = topicPartitionMapOption.orNull
      if (topicPartitionMap != null) {
        val offsets = topicPartitionMap.get(topicPartition)
        if (offsets != null && offsets.isDefined) {
          return offsets.get.downstreamOffset
        }
      }
    }

    -1L
  }

  def toGroupOffsetList: util.List[FederationGroupOffsetResponseData.GroupOffset] = {
    val result = new util.ArrayList[FederationGroupOffsetResponseData.GroupOffset]()
    offsetMappingMap.forEach { (groupId, innerMap) =>
      innerMap.forEach { (topicPartition, checkpoint) =>
        val groupOffset = new FederationGroupOffsetResponseData.GroupOffset
        groupOffset.setGroup(groupId)
        groupOffset.setTopic(topicPartition.topic())
        groupOffset.setPartition(topicPartition.partition())
        groupOffset.setUpstreamOffset(checkpoint.upstreamOffset())
        groupOffset.setDownstreamOffset(checkpoint.downstreamOffset())
        result.add(groupOffset)
      }
    }
    result
  }

  def scheduleLoadGroupAndOffsets(offsetsPartition: Int, coordinatorEpoch: Int): Unit = {
    val topicPartition = new TopicPartition(getMappingTopicName, offsetsPartition)
    info(s"Scheduling loading of offsets and group metadata from $topicPartition for epoch $coordinatorEpoch")
    val startTimeMs = time.milliseconds()
    // 注意：其实这里只会调用一次，并不是固定频率调用，其实就是交个某个线程去做异步处理
    scheduler.schedule(topicPartition.toString, () => loadGroupsAndOffsets(topicPartition, coordinatorEpoch, startTimeMs))
  }

  private def loadGroupsAndOffsets(topicPartition: TopicPartition,
                                          coordinatorEpoch: Int,
                                          startTimeMs: java.lang.Long): Unit = {
    if (!maybeUpdateCoordinatorEpoch(topicPartition.partition, Some(coordinatorEpoch))) {
      info(s"Not loading offsets and group metadata for $topicPartition " +
        s"in epoch $coordinatorEpoch since current epoch is ${epochForPartitionId.get(topicPartition.partition)}")
    } else {
      try {
        val schedulerTimeMs = time.milliseconds() - startTimeMs
        // 清空对应topicPartition中的数据，因为topic是固定单partition的，因此这个方法也只会被调用一次
        offsetMappingMap.clear()
        debug(s"Started loading offsets and group metadata from $topicPartition for epoch $coordinatorEpoch")
        // 执行加载动作
        doLoadMappingOffsets(topicPartition)
        val endTimeMs = time.milliseconds()
        val totalLoadingTimeMs = endTimeMs - startTimeMs
        info(s"Finished loading mm2 mapping offset from $topicPartition "
          + s"in $totalLoadingTimeMs milliseconds for epoch $coordinatorEpoch, of which " +
          s"$schedulerTimeMs milliseconds was spent in the scheduler.")
      } catch {
        case t: Throwable => error(s"Error loading mm2 offsets from $topicPartition", t)
      }
    }
  }

  private def doLoadMappingOffsets(topicPartition: TopicPartition): Unit = {
    // 方便实时查看LEO
    def logEndOffset: Long = replicaManager.getLogEndOffset(topicPartition).getOrElse(-1L)

    replicaManager.getLog(topicPartition) match {
      case None =>
        warn(s"Attempted to load offsets and group metadata from $topicPartition, but found no log")

      case Some(log) =>
        // buffer may not be needed if records are read from memory
        var buffer = ByteBuffer.allocate(0)

        // loop breaks if leader changes at any time during the load, since logEndOffset is -1
        var currOffset = log.logStartOffset

        // loop breaks if no records have been read, since the end of the log has been reached
        var readAtLeastOneRecord = true

        while (currOffset < logEndOffset && readAtLeastOneRecord && !shuttingDown.get()) {
          val fetchDataInfo = log.read(currOffset,
            maxLength = config.offsetsLoadBufferSize,
            isolation = FetchLogEnd,
            minOneMessage = true)

          readAtLeastOneRecord = fetchDataInfo.records.sizeInBytes > 0

          val memRecords = (fetchDataInfo.records: @unchecked) match {
            case records: MemoryRecords => records
            case fileRecords: FileRecords =>
              val sizeInBytes = fileRecords.sizeInBytes
              val bytesNeeded = Math.max(config.offsetsLoadBufferSize, sizeInBytes)

              // minOneMessage = true in the above log.read means that the buffer may need to be grown to ensure progress can be made
              if (buffer.capacity < bytesNeeded) {
                if (config.offsetsLoadBufferSize < bytesNeeded)
                  warn(s"Loaded offsets and group metadata from $topicPartition with buffer larger ($bytesNeeded bytes) than " +
                    s"configured offsets.load.buffer.size (${config.offsetsLoadBufferSize} bytes)")

                buffer = ByteBuffer.allocate(bytesNeeded)
              } else {
                buffer.clear()
              }

              fileRecords.readInto(buffer, 0)
              MemoryRecords.readableRecords(buffer)
          }

          addRecordsToCache(memRecords)
          memRecords.batches.forEach { batch => currOffset = batch.nextOffset }
        }
    }
  }

  def addRecordsToCache(memRecords: MemoryRecords): Unit = {
    if (memRecords != null) {
      memRecords.batches.forEach { batch =>
        for (record <- batch.asScala) {
          require(record.hasKey, "mm2 mapping offset entry key should not be null")

          val checkpoint = Checkpoint.deserializeRecord(record.key(), record.value())

          val topicPartitionMap = offsetMappingMap.computeIfAbsent(
            checkpoint.consumerGroupId(), _ => new ConcurrentHashMap[TopicPartition, Checkpoint])

          topicPartitionMap.put(checkpoint.topicPartition(), checkpoint)
          if (checkpoint.topicPartition().topic().contains("topic14")) {
            println(s"receive checkpoint is ${checkpoint}")
          }
        }
      }
    }
  }

  def fetchAllGroupCheckpoints(group: String): ConcurrentHashMap[TopicPartition, Checkpoint] = {
    offsetMappingMap.get(group)
  }


  private def maybeUpdateCoordinatorEpoch(partitionId: Int,
                                          epochOpt: Option[Int]): Boolean = {
    val updatedEpoch = epochForPartitionId.compute(partitionId, (_, currentEpoch) => {
      if (currentEpoch == null) {
        epochOpt.map(Int.box).orNull
      } else {
        epochOpt match {
          case Some(epoch) if epoch > currentEpoch => epoch
          case _ => currentEpoch
        }
      }
    })
    epochOpt.forall(_ == updatedEpoch)
  }



  def shutdown(): Unit = {
    shuttingDown.set(true)
    if (scheduler.isStarted)
      scheduler.shutdown()

    // TODO: clear the caches
  }
}
