package com.superior.datatunnel.core

import com.google.common.collect.Maps
import org.apache.commons.io.IOUtils
import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSessionExtensions

import java.nio.charset.StandardCharsets
import java.util.concurrent.ConcurrentMap
import scala.collection.JavaConverters._

class DataTunnelExtensions extends (SparkSessionExtensions => Unit) with Logging {
  override def apply(extensions: SparkSessionExtensions): Unit = {
    SparkLine.check(org.apache.spark.SPARK_VERSION)
    extensions.injectParser { (session, parser) =>
      if (session.sparkContext.getConf.get("spark.datatunnel.metrics.enabled", "true") == "true") {
        ExecutionListener.install(session.sparkContext)
      }
      new DataTunnelSqlParser(session, parser)
    }

    printGitInfo()
  }

  private def printGitInfo(): Unit = {
    var inputStream: java.io.InputStream = null
    try {
      inputStream = classOf[DataTunnelExtensions].getResourceAsStream("/git.datatunnel.properties")
      val text = IOUtils.toString(inputStream, StandardCharsets.UTF_8.name)
      logInfo("datatunnel build info: \n" + text)
    } catch {
      case e: Exception =>
        logError("Error reading file: " + e.getMessage)
    } finally if (inputStream != null) inputStream.close()
  }
}

object DataTunnelMetrics {
  val inputTaskRecords: ConcurrentMap[Long, Long] = Maps.newConcurrentMap()
  val outputTaskRecords: ConcurrentMap[Long, Long] = Maps.newConcurrentMap()

  def inputRecords(): Long = {
    inputTaskRecords.values().asScala.sum
  }

  def outputRecords(): Long = {
    outputTaskRecords.values().asScala.sum
  }

  def resetMetrics(): Unit = {
    inputTaskRecords.clear()
    outputTaskRecords.clear()
  }
}
