package org.apache.spark.sql.datatunnel.sql

import com.google.common.collect.Lists
import com.superior.datatunnel.common.util.{CommonUtils, ConnectorRegistry}
import com.superior.datatunnel.core.DataTunnelUtils
import io.github.melin.superior.parser.spark.antlr4.SparkSqlParser.DatatunnelHelpContext
import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference}
import org.apache.spark.sql.execution.command.LeafRunnableCommand
import org.apache.spark.sql.types.{DataTypes, Metadata, StructField, StructType}
import org.apache.spark.sql.{Row, SparkSession}

import java.util

/** @author
  *   melin 2021/6/28 2:23 下午
  */
case class DataTunnelHelpCommand(sqlText: String, ctx: DatatunnelHelpContext, @transient registry: ConnectorRegistry)
    extends LeafRunnableCommand
    with Logging {

  private val OUTPUT_TYPE = new StructType(
    Array[StructField](
      StructField(
        "type",
        DataTypes.StringType,
        nullable = true,
        Metadata.empty
      ),
      StructField("key", DataTypes.StringType, nullable = true, Metadata.empty),
      StructField(
        "notBlank",
        DataTypes.BooleanType,
        nullable = true,
        Metadata.empty
      ),
      StructField(
        "default",
        DataTypes.StringType,
        nullable = true,
        Metadata.empty
      ),
      StructField(
        "description",
        DataTypes.StringType,
        nullable = true,
        Metadata.empty
      )
    )
  )

  override lazy val output: Seq[Attribute] = OUTPUT_TYPE.fields.toList.map { field =>
    AttributeReference(field.name, field.dataType, field.nullable, field.metadata)()
  }

  override def run(sparkSession: SparkSession): Seq[Row] = {
    val name = CommonUtils.cleanQuote(ctx.value.getText)

    val rows: util.ArrayList[Row] = Lists.newArrayList()
    if (ctx.SINK() == null) {
      Option(registry.source(name)).foreach(source =>
        rows.addAll(DataTunnelUtils.describe(source, "Source", source.getOptionClass))
      )
    }
    if (ctx.SOURCE() == null) {
      Option(registry.sink(name)).foreach(sink =>
        rows.addAll(DataTunnelUtils.describe(sink, "Sink", sink.getOptionClass))
      )
    }
    sparkSession.createDataFrame(rows, OUTPUT_TYPE).collect()
  }
}
