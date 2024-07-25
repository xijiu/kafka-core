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

package kafka.server.offsetmapping

import kafka.cluster.BrokerEndPoint
import kafka.server.{BlockingSend, KafkaConfig, ReplicaFetcherBlockingSend, ZkMetadataCache}
import kafka.utils.Logging
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.metrics.Metrics
import org.apache.kafka.common.network.ListenerName
import org.apache.kafka.common.requests.{FederationOffsetMappingRequest, FederationOffsetMappingResponse}
import org.apache.kafka.common.utils.{LogContext, Time}

object FederationOffsetMappingManager extends Logging {

  private var blockingSend: BlockingSend = null
  private var metadataCache: ZkMetadataCache = null
  private var listenerName: ListenerName = null
  private var brokerConfig: KafkaConfig = null
  private var metrics: Metrics = null
  private var time: Time = null
  private var logContext: LogContext = null

  def initialize(brokerConfigPro: KafkaConfig,
                 metricsPro: Metrics,
                 timePro: Time,
                 zkMetadataCache: ZkMetadataCache,
                 logContextPro: LogContext): Unit = {
    brokerConfig = brokerConfigPro
    listenerName = brokerConfigPro.interBrokerListenerName
    metadataCache = zkMetadataCache
    metrics = metricsPro
    time = timePro
    logContext = logContextPro
  }

  private def initBlockingSend(): Unit = {
    if (blockingSend == null) {
      synchronized {
        if (blockingSend == null) {
          val metaBroker = metadataCache.getAliveBroker(brokerConfig.brokerId).get
          val node = metaBroker.endpoints(listenerName.value())
          val localEndPoint = BrokerEndPoint(node.id(), node.host(), node.port())
          blockingSend = new ReplicaFetcherBlockingSend(localEndPoint, brokerConfig, metrics, time, -100,
            s"broker-remote-offset-mapping", logContext)
        }
      }
    }
  }

  def syncGetTargetOffset(tp: TopicPartition, sourceOffset: Long): Long = {
    syncGetOffset(tp, sourceOffset, FederationOffsetMappingRequest.Type.SourceToTarget.`val`)
  }

  def syncGetSourceOffset(tp: TopicPartition, targetOffset: Long): Long = {
    syncGetOffset(tp, targetOffset, FederationOffsetMappingRequest.Type.TargetToSource.`val`)
  }

  private def syncGetOffset(tp: TopicPartition, offset: Long, typeInt: Int): Long = {
    initBlockingSend()
    val partitionInfo = metadataCache.getPartitionInfo(tp.topic(), tp.partition()).get

    val builder = new FederationOffsetMappingRequest.Builder(
      partitionInfo.leaderEpoch(),
      tp.topic(),
      tp.partition(),
      offset,
      typeInt)

    val leaderNode = metadataCache.getAliveBroker(partitionInfo.leader()).get.endpoints(listenerName.value())
    logger.info(s"for test ::: prepare send offsetMapping, leader node $leaderNode, request ${builder.build(0).data()}")
    val clientResponse = blockingSend.sendRequest(leaderNode, builder)
    logger.info(s"for test ::: prepare send offsetMapping, clientResponse $clientResponse")
    val fetchResponse = clientResponse.responseBody.asInstanceOf[FederationOffsetMappingResponse]
    fetchResponse.data().offsetResult()
  }

  def shutdown(): Unit = {
    info("FederationOffsetMappingManager shutting down")
    if (blockingSend != null) {
      blockingSend.close()
    }
    info("FederationOffsetMappingManager shutdown completed")
  }
}
