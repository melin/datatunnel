package com.superior.datatunnel.core

import org.apache.spark.{SparkContext, Success}
import org.apache.spark.internal.Logging
import org.apache.spark.scheduler._
import org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd

import scala.collection.mutable

/** Spark dispatches these events serially. Attempt counters do not imply target commits. */
private[core] class ExecutionListener extends SparkListener with Logging {
  private case class Counts(input: Long, output: Long, task: Long)
  private class Run {
    val completed = mutable.Map.empty[(Int, Int), Counts]
    var attempts = 0L
  }
  private val runs = mutable.Map.empty[String, Run]
  private val owners = mutable.Map.empty[Int, mutable.Set[String]]

  override def onJobStart(event: SparkListenerJobStart): Unit = {
    Option(event.properties).flatMap(p => Option(p.getProperty("spark.sql.execution.id"))).foreach { id =>
      runs.getOrElseUpdate(id, new Run)
      event.stageIds.foreach(stage => owners.getOrElseUpdate(stage, mutable.Set.empty) += id)
    }
  }

  override def onTaskEnd(event: SparkListenerTaskEnd): Unit = {
    owners.get(event.stageId).foreach { ids =>
      // Shared stages cannot be charged independently to every concurrent execution.
      if (ids.size == 1) {
        val run = runs(ids.head)
        run.attempts += 1
        val metrics = event.taskMetrics
        if (event.reason == Success && metrics != null) {
          val info = event.taskInfo
          val input = Option(metrics.inputMetrics).fold(0L)(_.recordsRead)
          val output = Option(metrics.outputMetrics).fold(0L)(_.recordsWritten)
          run.completed.update((event.stageId, info.index), Counts(input, output, info.taskId))
        }
      }
    }
  }

  override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
    case end: SparkListenerSQLExecutionEnd =>
      val id = end.executionId.toString
      runs.remove(id).foreach { run =>
        owners.values.foreach(_ -= id)
        owners.retain((_, ids) => ids.nonEmpty)
        val input = run.completed.values.map(_.input).sum
        val output = run.completed.values.map(_.output).sum
        // Keep the legacy view limited to the last completed execution.
        DataTunnelMetrics.resetMetrics()
        run.completed.values.foreach { c =>
          DataTunnelMetrics.inputTaskRecords.put(c.task, c.input)
          DataTunnelMetrics.outputTaskRecords.put(c.task, c.output)
        }
        logInfo(
          s"datatunnel execution=$id attempts=${run.attempts} successfulPartitions=${run.completed.size} " +
            s"read=$input written=$output committed=UNKNOWN"
        )
      }
    case _ =>
  }
}

private[core] object ExecutionListener {
  private val registered = new java.util.WeakHashMap[SparkContext, ExecutionListener]()
  def install(context: SparkContext): Unit = synchronized {
    if (!registered.containsKey(context)) {
      val listener = new ExecutionListener
      context.addSparkListener(listener)
      registered.put(context, listener)
    }
  }
}
