package com.superior.datatunnel.plugin.jdbc.support

import com.gitee.melin.bee.util.JdbcUtils
import com.mysql.cj.jdbc.JdbcStatement
import com.oceanbase.jdbc.OceanBaseStatement
import com.superior.datatunnel.api.{DataSourceType, DataTunnelException}
import org.apache.spark.internal.Logging
import org.apache.spark.sql.execution.datasources.jdbc.JdbcOptionsInWrite
import org.apache.spark.sql.jdbc.JdbcDialects
import org.apache.spark.sql.{DataFrame, Row}

import java.io.InputStream
import java.nio.charset.StandardCharsets

// https://gist.github.com/longcao/bb61f1798ccbbfa4a0d7b76e49982f84
object LoadDataSqlHelper extends Logging {

  private val fieldDelimiter = ",";

  def rowsToInputStream(rows: Iterator[Row]): InputStream = {
    val bytes = rows.flatMap { row =>
      val fields = row.toSeq.map {
        case null => "\\N"
        case value =>
          val raw = value match {
            case decimal: java.math.BigDecimal => decimal.toPlainString
            case _                             => value.toString
          }
          "\"" + raw.replace("\\", "\\\\").replace("\"", "\\\"") + "\""
      }
      fields.mkString("", fieldDelimiter, "\n").getBytes(StandardCharsets.UTF_8).iterator
    }
    () => if (bytes.hasNext) bytes.next() & 0xff else -1
  }

  def loadData(
      dataSourceType: DataSourceType,
      parameters: Map[String, String]
  )(df: DataFrame, loadCommand: String): Unit = {
    df.rdd.foreachPartition { rows =>
      val options = new JdbcOptionsInWrite(parameters)
      val dialect = JdbcDialects.get(options.url)
      val conn = dialect.createConnectionFactory(options)(-1)
      val statement = conn.createStatement();
      try {
        if (dataSourceType == DataSourceType.MYSQL) {
          val jdbcStatement = statement.asInstanceOf[JdbcStatement];
          jdbcStatement.setLocalInfileInputStream(rowsToInputStream(rows))
        } else if (dataSourceType == DataSourceType.OCEANBASE) {
          val jdbcStatement = statement.asInstanceOf[OceanBaseStatement];
          jdbcStatement.setLocalInfileInputStream(rowsToInputStream(rows))
        } else {
          throw new DataTunnelException(
            s"$dataSourceType not support load data"
          )
        }

        statement.execute(loadCommand)
      } finally {
        JdbcUtils.closeStatement(statement)
        JdbcUtils.closeConnection(conn)
      }
    }
  }
}
