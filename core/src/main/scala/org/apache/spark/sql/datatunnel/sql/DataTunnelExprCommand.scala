package org.apache.spark.sql.datatunnel.sql

import com.gitee.melin.bee.util.{JsonUtils, PasswordUtils}
import com.superior.datatunnel.api._
import com.superior.datatunnel.api.model.{DataTunnelSinkOption, DataTunnelSourceOption}
import com.superior.datatunnel.common.util.{CommonUtils, ConnectorRegistry}
import com.superior.datatunnel.core.DataTunnelUtils
import com.superior.datatunnel.api.DataSourceType._
import com.superior.datatunnel.core.DataTunnelUtils._
import io.github.melin.jobserver.spark.api.LogUtils
import io.github.melin.superior.parser.spark.antlr4.SparkSqlParser.DatatunnelExprContext
import org.apache.commons.lang3.StringUtils
import org.apache.commons.lang3.reflect.FieldUtils
import org.apache.spark.internal.Logging
import org.apache.spark.sql.execution.command.LeafRunnableCommand
import org.apache.spark.sql.{Row, SparkSession}

import java.util
import scala.collection.JavaConverters._

/** @author
  *   melin 2021/6/28 2:23 下午
  */
case class DataTunnelExprCommand(sqlText: String, ctx: DatatunnelExprContext, @transient registry: ConnectorRegistry)
    extends LeafRunnableCommand
    with Logging {

  override def run(sparkSession: SparkSession): Seq[Row] = {
    val sourceName = CommonUtils.cleanQuote(ctx.sourceName.getText)
    val sinkName = CommonUtils.cleanQuote(ctx.sinkName.getText)
    val sourceOpts = DataTunnelUtils.convertOptions(ctx.sourceOpts)
    val sinkOpts = DataTunnelUtils.convertOptions(ctx.sinkOpts)
    val transfromSql =
      if (ctx.transfromSql != null)
        CommonUtils.cleanQuote(ctx.transfromSql.getText)
      else null

    val sourceType = registry.legacyType(sourceName)
    val sinkType = registry.legacyType(sinkName)

    if (KAFKA == sourceType && !SUPPORT_STREAMING_SINKS.contains(sinkType)) {
      throw new DataTunnelException("kafka 数据源, 不支持写入: " + sinkType)
    }

    val sourceConnector =
      Option(registry.source(sourceName)).getOrElse(throw new DataTunnelException(s"Missing source: $sourceName"))
    val sinkConnector =
      Option(registry.sink(sinkName)).getOrElse(throw new DataTunnelException(s"Missing sink: $sinkName"))

    var errorMsg = s"source $sourceName not have parameter: "
    val sourceOption: DataTunnelSourceOption = CommonUtils.toJavaBean(
      sourceOpts,
      sourceConnector.getOptionClass,
      errorMsg
    )
    if (!sourceOption.getProperties.isEmpty) {
      val properties = JsonUtils.toJSONString(sourceOption.getProperties)
      val maskSql = PasswordUtils.mask(properties)
      logInfo(s"source: $sourceName, properties: " + maskSql)
    }

    sourceOption.setDataSourceType(sourceType)
    if (ctx.ctes() != null) {
      val cte = ctx.ctes()
      val cteSql = cte.start.getInputStream.getText(
        new org.antlr.v4.runtime.misc.Interval(cte.start.getStartIndex, cte.stop.getStopIndex)
      )
      sourceOption.setCteSql(cteSql)
    }

    errorMsg = s"sink $sinkName not have parameter: "
    val sinkOption: DataTunnelSinkOption =
      CommonUtils.toJavaBean(sinkOpts, sinkConnector.getOptionClass, errorMsg)
    sinkOption.setDataSourceType(sinkType)
    if (!sinkOption.getProperties.isEmpty) {
      val properties = JsonUtils.toJSONString(sinkOption.getProperties)
      val maskSql = PasswordUtils.mask(properties)
      logInfo(s"sink: $sinkName, properties: " + maskSql)
    }

    DataTunnelUtils.validateFields(sourceConnector, "Source", sourceOpts, sourceOption)
    DataTunnelUtils.validateFields(sinkConnector, "Sink", sinkOpts, sinkOption)

    // 校验 Option
    val sourceViolations = CommonUtils.VALIDATOR.validate(sourceOption)
    if (!sourceViolations.isEmpty) {
      val msg = sourceViolations.asScala
        .map(validator => validator.getMessage)
        .mkString("\n")
      throw new DataTunnelException("Source [" + sourceType + "] param is incorrect: \n" + msg)
    }
    val sinkViolations = CommonUtils.VALIDATOR.validate(sinkOption)
    if (!sinkViolations.isEmpty) {
      val msg = sinkViolations.asScala
        .map(validator => validator.getMessage)
        .mkString("\n")
      throw new DataTunnelException("sink [" + sinkType + "] param is incorrect: \n" + msg)
    }

    validateOptions(
      sourceName,
      sourceConnector,
      sourceOption,
      sinkName,
      sinkConnector,
      sinkOption
    )

    val transform = StringUtils.isNotBlank(transfromSql)
    val view = sourceOption.getSourceTempView
    if (transform && StringUtils.isBlank(view)) {
      throw new IllegalArgumentException("TRANSFORM requires source.options.sourceTempView")
    }

    val context = new DataTunnelContext
    context.setSql(sqlText)
    context.setSourceOption(sourceOption)
    context.setSinkOption(sinkOption)
    context.setTransfromSql(transfromSql)
    context.setSourceType(sourceType)
    context.setSinkType(sinkType)

    var cteView: Option[String] = None
    if (sourceOption.getCteSql != null) {
      if (sourceConnector.supportCte()) {
        val tableName = FieldUtils
          .readField(sourceOption, "tableName", true)
          .asInstanceOf[String]
        val sql = sourceOption.getCteSql + " select * from " + tableName;
        val tdlName = "tdl_datatunnel_cte_" + java.util.UUID.randomUUID().toString.replace("-", "")
        sparkSession.sql(sql).createTempView(tdlName)
        cteView = Some(tdlName)
        FieldUtils.writeField(sourceOption, "tableName", tdlName, true)
      } else {
        throw new DataTunnelException(
          "source " + sourceName + " not support cte"
        )
      }
    }
    // Kafka runs the sink and awaits termination inside read. Failures propagate to the caller.
    var df =
      try sourceConnector.read(context)
      finally cteView.foreach(name => sparkSession.catalog.dropTempView(name))
    if (sourceType == KAFKA) {
      return Seq.empty[Row]
    }

    if (transform) {
      df.createTempView(view)
      try {
        df = sparkSession.sql(transfromSql)
        df.schema // Resolve the input before removing the temporary view.
      } finally sparkSession.catalog.dropTempView(view)
    } else {
      val sql = CommonUtils.genOutputSql(
        df,
        sourceOption.getColumns,
        sinkOption.getColumns,
        sinkOption.getDataSourceType
      )
      logInfo("temp output sql: " + sql)
      df = context.getSparkSession.sql(sql)
    }

    val schemaInfo = df.schema.treeString(Int.MaxValue)
    LogUtils.info("source schema: \n" + schemaInfo)

    sinkConnector.createTable(df, context)
    sinkConnector.sink(df, context)
    printMetrics(sparkSession)
    Seq.empty[Row]
  }

  private def printMetrics(spark: SparkSession): Unit = {
    val metrics = new util.ArrayList[util.HashMap[String, String]]()
    spark.sharedState.statusStore
      .executionsList()
      .foreach(execution => {
        val map = new util.HashMap[String, String]
        map.put("executionId", execution.executionId.toString)
        execution.metrics.foreach(metric => {
          if (execution.metricValues != null && metric.accumulatorId != null) {
            val numPartsOpt = execution.metricValues.get(metric.accumulatorId)
            if (numPartsOpt.isDefined) {
              map.put(metric.name, numPartsOpt.get)
            }
          }
        })
      })

    logInfo("execution metrics:" + JsonUtils.toJSONString(metrics))
  }

  def validateOptions(
      sourceName: String,
      source: DataTunnelSource,
      sourceOption: DataTunnelSourceOption,
      sinkName: String,
      sink: DataTunnelSink,
      sinkOption: DataTunnelSinkOption
  ): Unit = {
    if (!source.optionalOptions().isEmpty) {
      sourceOption.getProperties.asScala.foreach(item => {
        if (!source.optionalOptions().contains(item._1)) {
          val keys = source
            .optionalOptions()
            .asScala
            .map(key => "properties." + key)
            .mkString(",")
          throw new DataTunnelException(
            s"source $sourceName not have param: properties.${item._1}, Available options: ${keys}"
          )
        }
      })
    }

    if (!sink.optionalOptions().isEmpty) {
      sinkOption.getProperties.asScala.foreach(key => {
        if (!sink.optionalOptions().contains(key._1)) {
          val keys = sink
            .optionalOptions()
            .asScala
            .map(key => "properties." + key)
            .mkString(",")
          throw new DataTunnelException(
            s"sink $sinkName not have param: properties.${key}, Available options: ${keys}"
          )
        }
      })
    }
  }
}
