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

import kafka.mm2.SourceAndTargetOffsetHandler.LeaderEpochCheckpointFilenameTmp
import kafka.utils.CoreUtils.inWriteLock
import org.apache.kafka.common.errors.KafkaStorageException
import org.apache.kafka.common.record.{MM2, MemoryRecords, MutableRecordBatch, Record}
import org.apache.kafka.common.utils.{ByteUtils, Utils}

import java.io._
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.StandardOpenOption
import java.util.concurrent.locks.ReentrantReadWriteLock
import scala.collection.immutable.TreeMap


object SourceAndTargetOffsetHandler {
  private val LeaderEpochCheckpointFilename = "source-target-offset-mapping"
  private val LeaderEpochCheckpointFilenameTmp = "source-target-offset-mapping.tmp"

  def newFile(dir: File): File = new File(dir, LeaderEpochCheckpointFilename)
}

/**
 * This class persists a map of (LeaderEpoch => Offsets) to a file (for a certain replica)
 *
 * The format in the LeaderEpoch checkpoint file is like this:
 * -----checkpoint file begin------
 * 0                <- LeaderEpochCheckpointFile.currentVersion
 * 2                <- following entries size
 * 0  1     <- the format is: leader_epoch(int32) start_offset(int64)
 * 1  2
 * -----checkpoint file end----------
 */
class SourceAndTargetOffsetHandler(val dirFile: File, val file: File) {

  private val lock = new ReentrantReadWriteLock()
  private var offsetMap = TreeMap.empty[Long, Long]

//  private var currentSourceOffset: Long = -1L
//  private var currentTargetOffset: Long = -1L
  private var lastStoreSourceOffset: Long = -1L
//  private var lastStoreTargetOffset: Long = -1L
  private var lastStoreTimeStamp: Long = -1L
  private var lastGlobalStoreTimeStamp: Long = -1L
  private var fileChannel: FileChannel = null

  // 类初始化的时候，就要讲文件内容加载进来
  init(file)

  private def init(file: File): Unit = {
    inWriteLock(lock) {
      if (!file.exists()) {
        file.createNewFile()
      }
      val dis = new DataInputStream(new FileInputStream(file))

      // 每次读取8个字节（一个long类型的大小），直到到达文件末尾
      while (dis.available() >= 16) {
        val sourceOffset = dis.readLong()
        val targetOffset = dis.readLong()
        offsetMap += (sourceOffset -> targetOffset)
      }
      // 关闭数据流
      dis.close()
      fileChannel = FileChannel.open(file.toPath, StandardOpenOption.CREATE, StandardOpenOption.READ,
        StandardOpenOption.WRITE)
    }
  }

  private def calculateSourceOffset(records: MemoryRecords): Long = {
    var lastBatch: MutableRecordBatch = null
    records.batches().forEach(batchTmp => {
      lastBatch = batchTmp
    })

    var lastRecord: Record = null
    if (lastBatch != null) {
      lastBatch.forEach(record => {
        lastRecord = record
      })
    }

    if (lastRecord != null) {
      val headers = lastRecord.headers()
      headers.foreach(header => {
        if (MM2.sourceOffsetHeaderKey.equals(header.key())) {
          return ByteUtils.bytesToLong(header.value())
        }
      })
    }

    -1
  }

  def write(records: MemoryRecords, targetOffset: Long, logStartOffset: Long): Unit = {
    if (lock.isWriteLocked) {
      return
    }

    val now = System.currentTimeMillis()
    if (now - lastStoreTimeStamp > 30 * 1000) {
      inWriteLock(lock) {
        val sourceOffset = calculateSourceOffset(records)
        if (sourceOffset > lastStoreSourceOffset) {
          lastStoreTimeStamp = now
          offsetMap += (sourceOffset -> targetOffset)
          fileChannel.write(ByteBuffer.allocate(8).putLong(sourceOffset))
          fileChannel.write(ByteBuffer.allocate(8).putLong(targetOffset))
          lastStoreSourceOffset = sourceOffset
        }
      }
    }
    // 每隔一段时间，需要全量替换一下所有的KV对儿，将已经过期的数据清除，毕竟offsetMap一直增长造成OOM
    if (now - lastGlobalStoreTimeStamp > 60 * 60 * 1000) {
      inWriteLock(lock) {
        try {
          val tmpFile = new File(dirFile, LeaderEpochCheckpointFilenameTmp)
          if (tmpFile.exists()) {
            tmpFile.delete()
          }
          tmpFile.createNewFile()
          val tmpChannel = FileChannel.open(tmpFile.toPath, StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE)

          // 删除那些比logStartOffset还小的元素
          offsetMap = offsetMap.filter {case (key, _) => key >= logStartOffset}
          offsetMap.foreach { case (sourceOffset, targetOffset) =>
            tmpChannel.write(ByteUtils.longToByteBuffer(sourceOffset))
            tmpChannel.write(ByteUtils.longToByteBuffer(targetOffset))
          }

          Utils.atomicMoveWithFallback(tmpFile.toPath, file.toPath)
          lastGlobalStoreTimeStamp = now
          println(s"for test ::: update global source and target offset")
        } catch {
          case e: IOException =>
            val msg = s"MM2, switch tmp file to normal failed"
            throw new KafkaStorageException(msg, e)
        }
      }
    }
  }

  def read(sourceOffset: Long, logStartOffset: Long): Long = {
    val targetOffset = offsetMap.rangeTo(sourceOffset).lastOption

    targetOffset match {
      case Some((key, value)) =>
        println(s"for test ::: need find userTargetOffset: $targetOffset, find entry, sourceOffset $key, targetOffset $value")
        value
      case None =>
        println(s"for test ::: need find userTargetOffset: $targetOffset, but do not find, so return logStartOffset $logStartOffset")
        logStartOffset
    }
  }
}
