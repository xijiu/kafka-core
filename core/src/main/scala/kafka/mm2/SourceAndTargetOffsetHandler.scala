/**
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package kafka.mm2

import kafka.log.Log
import kafka.rebalance.SourceAndTargetOffsetStore
import kafka.utils.CoreUtils.inWriteLock
import kafka.utils.Logging
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.errors.KafkaStorageException
import org.apache.kafka.common.internals.Topic
import org.apache.kafka.common.record.{MM2, MemoryRecords, Record}
import org.apache.kafka.common.utils.ByteUtils

import java.io._
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.StandardOpenOption
import java.util.concurrent.locks.ReentrantReadWriteLock
import scala.collection.immutable.TreeMap
import scala.collection.mutable


object SourceAndTargetOffsetHandler {
  def newFile(dir: File): File = new File(dir, SourceAndTargetOffsetStore.sourceTargetOffsetMappingFilename)

  def calculateSourceOffset(records: MemoryRecords): Long = {
    var lastRecord: Record = null
    records.records().forEach(record => {
      lastRecord = record
    })

    val headers = lastRecord.headers()
    headers.foreach(header => {
      if (MM2.sourceOffsetHeaderKey.equals(header.key())) {
        return ByteUtils.bytesToLong(header.value())
      }
    })

    -1L
  }
}

/**
 *
 */
class SourceAndTargetOffsetHandler(val dirFile: File, val file: File,
                                   val topicPartition: TopicPartition) extends Logging {

  private val lock = new ReentrantReadWriteLock()
  private var sourceToTargetOffsetMap = TreeMap.empty[Long, Long]
  private var targetToSourceOffsetMap = TreeMap.empty[Long, Long]
  private var sourceToTargetOffsetLinkedMap = mutable.LinkedHashMap.empty[Long, Long]
  private var targetToSourceOffsetLinkedMap = mutable.LinkedHashMap.empty[Long, Long]

  private var lastStoreTargetOffset: Long = -1L
  private var lastStoreTimeStamp: Long = -1L
  private var lastGlobalStoreTimeStamp: Long = -1L
  private var fileChannel: FileChannel = null

  // 类初始化的时候，就要将文件内容加载进来
  init()

  def close(): Unit = {
    sourceToTargetOffsetMap = TreeMap.empty[Long, Long]
    targetToSourceOffsetMap = TreeMap.empty[Long, Long]
    sourceToTargetOffsetLinkedMap = mutable.LinkedHashMap.empty[Long, Long]
    targetToSourceOffsetLinkedMap = mutable.LinkedHashMap.empty[Long, Long]
    lastStoreTargetOffset = -1L
    lastStoreTimeStamp = -1L
    lastGlobalStoreTimeStamp = -1L
    if (fileChannel != null) {
      fileChannel.close()
    }
  }

  private def init(): Unit = {
    if (!validTopic()) {
      return
    }
    inWriteLock(lock) {
      reloadOffsetMap()
      reloadFileChannel()
    }
  }

  /**
   * 是否为有效topic，当前只生成业务topic的映射关系，kafka内部topic、非remote的topic，均不生成
   */
  private def validTopic(): Boolean = {
    val topic = topicPartition.topic()
    if (Topic.isInternal(topic)
      || !Log.isRemoteTopic(topic)
      || isMM2InternalRemoteTopic(topic)) {
      return false
    }
    true
  }

  private def isMM2InternalRemoteTopic(topic: String): Boolean = {
    if (Log.isRemoteTopic(topic)) {
      if (topic.contains("heartbeats") || topic.contains("checkpoints.internal")) {
        return true
      }
    }
    false
  }

  private def reloadFileChannel(): Unit = {
    if (!validTopic()) {
      return
    }
    inWriteLock(lock) {
      if (fileChannel != null) {
        fileChannel.close()
      }
      fileChannel = FileChannel.open(file.toPath, StandardOpenOption.WRITE, StandardOpenOption.APPEND)
    }
  }

  private def reloadOffsetMap(): Unit = {
    if (!validTopic()) {
      return
    }
    inWriteLock(lock) {
      if (!file.exists()) {
        file.createNewFile()
      }
      val dis = new DataInputStream(new FileInputStream(file))

      if (sourceToTargetOffsetMap.nonEmpty) {
        sourceToTargetOffsetMap = TreeMap.empty[Long, Long]
      }
      if (targetToSourceOffsetMap.nonEmpty) {
        targetToSourceOffsetMap = TreeMap.empty[Long, Long]
      }
      if (sourceToTargetOffsetLinkedMap.nonEmpty) {
        sourceToTargetOffsetLinkedMap = mutable.LinkedHashMap.empty[Long, Long]
      }
      if (targetToSourceOffsetLinkedMap.nonEmpty) {
        targetToSourceOffsetLinkedMap = mutable.LinkedHashMap.empty[Long, Long]
      }
      // 每次读取8个字节（一个long类型的大小），直到到达文件末尾
      while (dis.available() >= 16) {
        val sourceOffset = dis.readLong()
        val targetOffset = dis.readLong()
        sourceToTargetOffsetMap += (sourceOffset -> targetOffset)
        targetToSourceOffsetMap += (targetOffset -> sourceOffset)
        sourceToTargetOffsetLinkedMap += (sourceOffset -> targetOffset)
        targetToSourceOffsetLinkedMap += (targetOffset -> sourceOffset)
      }
      // 关闭数据流
      dis.close()
    }

  }

  /**
   * 是否为有效的source、target位点
   */
  private def isValidSourceAndTargetOffset(sourceOffset: Long, targetOffset: Long): Boolean = {
    if (sourceToTargetOffsetMap.isEmpty || targetToSourceOffsetMap.isEmpty) {
      return true
    }
    if (sourceToTargetOffsetMap.lastKey >= sourceOffset || targetToSourceOffsetMap.lastKey >= targetOffset) {
      return false
    }

    true
  }

  def write(records: MemoryRecords, targetOffset: Long, logStartOffset: Long): Unit = {
    if (!validTopic()) {
      return
    }
    if (lock.isWriteLocked) {
      return
    }
    if (lastStoreTargetOffset != -1L && (targetOffset - lastStoreTargetOffset) < 20) {
      return
    }

    val now = System.currentTimeMillis()
    if (now - lastStoreTimeStamp > 10 * 1000) {
      inWriteLock(lock) {
        val sourceOffset = SourceAndTargetOffsetHandler.calculateSourceOffset(records)
        if (isValidSourceAndTargetOffset(sourceOffset, targetOffset)) {
          lastStoreTimeStamp = now
          // 维护内存中的数据结构
          storeToMemoryOffsetMap(sourceOffset, targetOffset)

          val byteBuffer = ByteBuffer.allocate(16)
          byteBuffer.putLong(sourceOffset)
          byteBuffer.putLong(targetOffset)
          byteBuffer.flip()
          while (byteBuffer.hasRemaining) {
            fileChannel.write(byteBuffer)
          }

          lastStoreTargetOffset = targetOffset
        }
      }
    }

    maybeGlobalStore(now, logStartOffset)
  }

  private def storeToMemoryOffsetMap(sourceOffset: Long, targetOffset: Long): Unit = {
    var maxSourceOffset = -1L
    var maxTargetOffset = -1L
    if (sourceToTargetOffsetMap.nonEmpty) {
      val lastElement: (Long, Long) = sourceToTargetOffsetMap.last
      maxSourceOffset = lastElement._1
      maxTargetOffset = lastElement._2
      if (maxSourceOffset >= sourceOffset) {
        info(s"for test ::: maxSourceOffset: ${maxSourceOffset}, sourceOffset: ${sourceOffset}")
        return
      }
    }

    sourceToTargetOffsetMap += (sourceOffset -> targetOffset)
    targetToSourceOffsetMap += (targetOffset -> sourceOffset)
    sourceToTargetOffsetLinkedMap += (sourceOffset -> targetOffset)
    targetToSourceOffsetLinkedMap += (targetOffset -> sourceOffset)
    if (sourceToTargetOffsetMap.size <= 3) {
      info(s"for test ::: sourceToTargetOffsetMap topicPartition ${topicPartition} content $sourceToTargetOffsetMap")
      info(s"for test ::: targetToSourceOffsetMap topicPartition ${topicPartition} content $targetToSourceOffsetMap")
      return
    }

    val option = sourceToTargetOffsetMap.maxBefore(maxSourceOffset)
    if (option.isDefined) {
      val maxSourceOffset2 = option.get._1
      val maxTargetOffset2 = option.get._2
      if ((sourceOffset - maxSourceOffset == targetOffset - maxTargetOffset)
        && (maxSourceOffset - maxSourceOffset2 == maxTargetOffset - maxTargetOffset2)) {
        sourceToTargetOffsetMap -= maxSourceOffset
        targetToSourceOffsetMap -= maxTargetOffset
      }
    }

    info(s"for test ::: sourceToTargetOffsetMap topicPartition ${topicPartition} content $sourceToTargetOffsetMap")
    info(s"for test ::: targetToSourceOffsetMap topicPartition ${topicPartition} content $targetToSourceOffsetMap")
    info(s"for test ::: sourceToTargetOffsetLinkedMap topicPartition ${topicPartition} content $sourceToTargetOffsetLinkedMap")
    info(s"for test ::: targetToSourceOffsetLinkedMap topicPartition ${topicPartition} content $targetToSourceOffsetLinkedMap")
  }

  private def maybeGlobalStore(now: Long, logStartOffset: Long): Unit = {
    // 每隔一段时间，需要全量替换一下所有的KV对儿，将已经过期的数据清除，毕竟offsetMap一直增长造成OOM
    // 60 * 60 * 1000 TODO 临时改成20秒
    if (now - lastGlobalStoreTimeStamp > 20 * 1000) {
      inWriteLock(lock) {
        try {
          val begin = System.currentTimeMillis()
          // 替换全局存储的KV文件
          SourceAndTargetOffsetStore.executeGlobalStore(logStartOffset, dirFile)
          // 重新加载FileChannel
          reloadFileChannel()
          // 重新加载内存文件
          reloadOffsetMap()
          lastGlobalStoreTimeStamp = now
          info(s"update global source and target offset, time cost ${System.currentTimeMillis() - begin}")
        } catch {
          case e: IOException =>
            val msg = s"MM2, switch tmp file to normal failed"
            throw new KafkaStorageException(msg, e)
        }
      }
    }
  }

  def read(sourceOffset: Long, logStartOffset: Long): Long = {
    if (!validTopic()) {
      warn(s"The topic partition is invalid, but read method invoked, TP $topicPartition")
      return -1L
    }
    val targetOffsetOption = sourceToTargetOffsetMap.get(sourceOffset)
    if (targetOffsetOption.isDefined) {
      // 这种情况是直接找到了目标值
      return targetOffsetOption.get
    }


    val targetOffsetSmall = sourceToTargetOffsetMap.maxBefore(sourceOffset)
    if (targetOffsetSmall.isDefined) {
      val smallSourceOffset = targetOffsetSmall.get._1
      val smallTargetOffset = targetOffsetSmall.get._2
      val diff = sourceOffset - smallSourceOffset
      smallTargetOffset + diff
    } else {
      info(s"can't find target offset, sourceOffset $sourceOffset, so return logStartOffset $logStartOffset")
      logStartOffset
    }
  }

  def readSourceOffsetFromTarget(targetOffset: Long): Long = {
    if (!validTopic()) {
      warn(s"The topic partition is invalid, but readSourceOffsetFromTarget method invoked, TP $topicPartition")
      return -1L
    }
    val sourceOffsetOption = targetToSourceOffsetMap.get(targetOffset)
    if (sourceOffsetOption.isDefined) {
      // 这种情况是直接找到了目标值
      return sourceOffsetOption.get
    }


    val sourceOffsetSmall = targetToSourceOffsetMap.maxBefore(targetOffset)
    if (sourceOffsetSmall.isDefined) {
      val smallTargetOffset = sourceOffsetSmall.get._1
      val smallSourceOffset = sourceOffsetSmall.get._2
      val diff = targetOffset - smallTargetOffset
      smallSourceOffset + diff
    } else {
      info(s"can't find target offset, current topicPartition $topicPartition targetOffset $targetOffset, so return -1")
      -1L
    }
  }
}
