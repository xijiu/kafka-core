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

package kafka

import joptsimple.OptionParser
import kafka.server.{KafkaConfig, KafkaRaftServer, KafkaServer, Server}
import kafka.utils.Implicits._
import kafka.utils.{CommandLineUtils, Exit, Logging, ToolsUtils}
import org.apache.kafka.common.utils._

import java.util.Properties
import scala.jdk.CollectionConverters._

object Kafka2 extends Logging {

  def getPropsFromArgs(args: Array[String]): Properties = {
    val optionParser = new OptionParser(false)
    val overrideOpt = optionParser.accepts("override", "Optional property that should override values set in server.properties file")
      .withRequiredArg()
      .ofType(classOf[String])
    // This is just to make the parameter show up in the help output, we are not actually using this due the
    // fact that this class ignores the first parameter which is interpreted as positional and mandatory
    // but would not be mandatory if --version is specified
    // This is a bit of an ugly crutch till we get a chance to rework the entire command line parsing
    optionParser.accepts("version", "Print version information and exit.")

    if (args.length == 0 || args.contains("--help")) {
      CommandLineUtils.printUsageAndDie(optionParser,
        "USAGE: java [options] %s server.properties [--override property=value]*".format(this.getClass.getCanonicalName.split('$').head))
    }

    if (args.contains("--version")) {
      CommandLineUtils.printVersionAndDie()
    }

    val props = Utils.loadProps(args(0))

    if (args.length > 1) {
      val options = optionParser.parse(args.slice(1, args.length): _*)

      if (options.nonOptionArguments().size() > 0) {
        CommandLineUtils.printUsageAndDie(optionParser, "Found non argument parameters: " + options.nonOptionArguments().toArray.mkString(","))
      }

      props ++= CommandLineUtils.parseKeyValueArgs(options.valuesOf(overrideOpt).asScala)
    }
    props
  }

  private def buildServer(props: Properties): Server = {
    val config = KafkaConfig.fromProps(props, false)
    if (config.requiresZookeeper) {
      new KafkaServer(
        config,
        Time.SYSTEM,
        threadNamePrefix = None,
        enableForwarding = false
      )
    } else {
      new KafkaRaftServer(
        config,
        Time.SYSTEM,
        threadNamePrefix = None
      )
    }
  }

  def main(args: Array[String]): Unit = {
    var newArgs = args
    if (ToolsUtils.isMac) {
      newArgs = Array("/Users/likangning/product/kafka-core/config/server.properties")
      ToolsUtils.loadLog4jConfigurations("/Users/likangning/product/kafka-core/core/src/main/resources/log4j.properties", "/Users/likangning/kafka/logs/kafka2")
      if (ToolsUtils.isDeveloperSean) {
        ToolsUtils.loadLog4jConfigurations("/Users/sean/Documents/cecloud/kafka/kafka-core/core/src/main/resources/log4j.properties", "/Users/sean/kafka/__cluster2")
        newArgs = Array("/Users/sean/Documents/cecloud/kafka/kafka-core/config/server.properties")
      }
      if (ToolsUtils.isDeveloperJmc){
        ToolsUtils.loadLog4jConfigurations("/Users/hao/repo/kafka-core/config/log4j.properties", "/Users/hao/dumps/kafka/__cluster2")
        newArgs = Array("/Users/hao/repo/kafka-core/config/server.properties")
      }
    }

    try {
      // args中配置kafka启动配置路径：server2.properties
      val serverProps = getPropsFromArgs(newArgs)
      if (ToolsUtils.isMac) {
        serverProps.setProperty("kafka.logs.dir", "/Users/likangning/kafka/kafka2")
        serverProps.setProperty("log.dirs", "/Users/likangning/kafka/kafka2")
        serverProps.setProperty("zookeeper.connect", "localhost:2181/kafka226")
        serverProps.setProperty("listeners", "PLAINTEXT://:9093")
        serverProps.setProperty("federation.seq", "2")
        serverProps.setProperty("federation.local.cluster.name", "__cluster2")
        serverProps.setProperty("federation.remote.cluster.name", "__cluster1")
        if (ToolsUtils.isDeveloperSean) {
          serverProps.setProperty("kafka.logs.dir", "/Users/sean/kafka/__cluster2")
          serverProps.setProperty("log.dirs", "/Users/sean/kafka/__cluster2")
          serverProps.setProperty("zookeeper.connect", "localhost:2181/__cluster112")
          serverProps.setProperty("listeners", "PLAINTEXT://:9093")
          serverProps.setProperty("federation.seq", "2")
          serverProps.setProperty("federation.local.cluster.name", "__cluster2")
          serverProps.setProperty("federation.remote.cluster.name", "__cluster1")
        }
        if (ToolsUtils.isDeveloperJmc) {
          serverProps.setProperty("kafka.logs.dir", "/Users/hao/dumps/kafka/__cluster2")
          serverProps.setProperty("log.dirs", "/Users/hao/dumps/kafka/__cluster2")
          serverProps.setProperty("zookeeper.connect", "localhost:2181/__cluster2")
          serverProps.setProperty("listeners", "PLAINTEXT://:9093")
          serverProps.setProperty("federation.seq", "2")
          serverProps.setProperty("federation.local.cluster.name", "__cluster2")
          serverProps.setProperty("federation.remote.cluster.name", "__cluster1")
          serverProps.setProperty("log.retention.total.bytes", "32212254720")
          serverProps.setProperty("log.segment.bytes", "1073741824")
        }
      }
      println(s"for test ::: serverProps are $serverProps")
      val server = buildServer(serverProps)

      try {
        if (!OperatingSystem.IS_WINDOWS && !Java.isIbmJdk)
          new LoggingSignalHandler().register()
      } catch {
        case e: ReflectiveOperationException =>
          warn("Failed to register optional signal handler that logs a message when the process is terminated " +
            s"by a signal. Reason for registration failure is: $e", e)
      }

      // attach shutdown handler to catch terminating signals as well as normal termination
      Exit.addShutdownHook("kafka-shutdown-hook", {
        try server.shutdown()
        catch {
          case _: Throwable =>
            fatal("Halting Kafka.")
            // Calling exit() can lead to deadlock as exit() can be called multiple times. Force exit.
            Exit.halt(1)
        }
      })

      try server.startup()
      catch {
        case _: Throwable =>
          // KafkaServer.startup() calls shutdown() in case of exceptions, so we invoke `exit` to set the status code
          fatal("Exiting Kafka.")
          Exit.exit(1)
      }

      server.awaitShutdown()
    }
    catch {
      case e: Throwable =>
        fatal("Exiting Kafka due to fatal exception", e)
        Exit.exit(1)
    }
    Exit.exit(0)
  }
}
