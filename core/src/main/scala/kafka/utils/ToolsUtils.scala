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
package kafka.utils

import joptsimple.OptionParser
import org.apache.kafka.common.{Metric, MetricName}
import org.apache.log4j.PropertyConfigurator

import java.io.{FileInputStream, IOException}
import java.util.Properties
import scala.collection.mutable
import scala.jdk.CollectionConverters.SetHasAsScala

object ToolsUtils {

  def validatePortOrDie(parser: OptionParser, hostPort: String) = {
    val hostPorts: Array[String] = if (hostPort.contains(','))
      hostPort.split(",")
    else
      Array(hostPort)
    val validHostPort = hostPorts.filter { hostPortData =>
      org.apache.kafka.common.utils.Utils.getPort(hostPortData) != null
    }
    val isValid = !validHostPort.isEmpty && validHostPort.size == hostPorts.length
    if (!isValid)
      CommandLineUtils.printUsageAndDie(parser, "Please provide valid host:port like host1:9091,host2:9092\n ")
  }

  /**
   * print out the metrics in alphabetical order
   *
   * @param metrics the metrics to be printed out
   */
  def printMetrics(metrics: mutable.Map[MetricName, _ <: Metric]): Unit = {
    var maxLengthOfDisplayName = 0

    val sortedMap = metrics.toSeq.sortWith((s, t) =>
      Array(s._1.group(), s._1.name(), s._1.tags()).mkString(":")
        .compareTo(Array(t._1.group(), t._1.name(), t._1.tags()).mkString(":")) < 0
    ).map {
      case (key, value) =>
        val mergedKeyName = Array(key.group(), key.name(), key.tags()).mkString(":")
        if (maxLengthOfDisplayName < mergedKeyName.length) {
          maxLengthOfDisplayName = mergedKeyName.length
        }
        (mergedKeyName, value.metricValue)
    }
    println(s"\n%-${maxLengthOfDisplayName}s   %s".format("Metric Name", "Value"))
    sortedMap.foreach {
      case (metricName, value) =>
        val specifier = value match {
          case _@(_: java.lang.Float | _: java.lang.Double) => "%.3f"
          case _ => "%s"
        }
        println(s"%-${maxLengthOfDisplayName}s : $specifier".format(metricName, value))
    }
  }

  def isMac: Boolean = {
    val osName = System.getProperty("os.name").toLowerCase
    osName.contains("mac")
  }

  def isDeveloperSean: Boolean = {
    val userName = System.getProperty("user.name").toLowerCase
    userName == "sean"
  }

  def isDeveloperJmc: Boolean = {
    val userName = System.getProperty("user.name").toLowerCase
    println(userName)
    userName == "hao"
  }

  def loadLog4jConfigurations(log4jFilePath: String, kafkaLogDir: String): Unit = {
    var fis: FileInputStream = null
    val log4jProperties = new Properties()
    try {
      fis = new FileInputStream(log4jFilePath)
      log4jProperties.load(fis)
    } catch {
      case e: IOException =>
        println("log4j配置加载失败")
        e.printStackTrace()
    } finally {
      if (fis != null) {
        try {
          fis.close()
        } catch {
          case closeFileStreamException: IOException => println("关闭文件流时发生错误")
        }
      }
    }

    log4jProperties.stringPropertyNames().asScala.foreach { key =>
      val value = log4jProperties.getProperty(key)
      if (value.contains("\\$\\{kafka.log.dir\\}")) {
        val updatedValue = value.replace("\\$\\{kafka.log.dir\\}", kafkaLogDir)
        log4jProperties.setProperty(key, updatedValue)
      }
    }
    PropertyConfigurator.configure(log4jProperties)
  }
}
