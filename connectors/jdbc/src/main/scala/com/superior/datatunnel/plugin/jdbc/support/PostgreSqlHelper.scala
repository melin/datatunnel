package com.superior.datatunnel.plugin.jdbc.support

import com.gitee.melin.bee.util.JdbcUtils
import com.google.common.collect.Lists
import com.superior.datatunnel.plugin.jdbc.Constants
import org.apache.commons.lang3.StringUtils
import org.apache.spark.internal.Logging
import org.apache.spark.sql.execution.datasources.jdbc.JdbcOptionsInWrite
import org.apache.spark.sql.jdbc.JdbcDialects

import java.io.InputStream
import org.apache.spark.sql.{DataFrame, Row}
import org.postgresql.copy.CopyManager
import org.postgresql.core.BaseConnection

import java.nio.charset.StandardCharsets
import java.util
import scala.collection.JavaConverters._

// https://gist.github.com/longcao/bb61f1798ccbbfa4a0d7b76e49982f84
object PostgreSqlHelper extends Logging {

  def rowsToInputStream(rows: Iterator[Row]): InputStream = {
    val bytes = rows.flatMap { row =>
      val fields = row.toSeq.map {
        case null => "\\N"
        case value =>
          val raw = value match {
            case decimal: java.math.BigDecimal => decimal.toPlainString
            case _                             => value.toString
          }
          require(!raw.contains('\u0000'), "COPY text cannot contain NUL")
          raw
            .replace("\\", "\\\\")
            .replace(Constants.FIELD_DELIMITER, "\\001")
            .replace("\r", "\\r")
            .replace("\n", "\\n")
      }
      fields.mkString("", Constants.FIELD_DELIMITER, "\n").getBytes(StandardCharsets.UTF_8).iterator
    }
    () => if (bytes.hasNext) bytes.next() & 0xff else -1
  }

  def buildUpsertPGSql(
      tableName: String,
      tempTableName: String,
      columns: util.List[String],
      upsertKeyColumns: Array[String]
  ): String = {

    val updateColumns = columns.asScala
      .filter(name => !upsertKeyColumns.contains(name))
      .map(name => name)
    val updateSetSql = "DO UPDATE SET \n\t" +
      updateColumns.map(col => s"$col = excluded.${col}").mkString(",\n\t")

    val sqlBuilder: StringBuilder = new StringBuilder
    sqlBuilder
      .append("insert into ")
      .append(tableName)
      .append("(")
      .append(StringUtils.join(columns, ","))
      .append(")\n")
    sqlBuilder
      .append("select ")
      .append(StringUtils.join(columns, ","))
      .append("\n")
    sqlBuilder.append("\tfrom ").append(tempTableName).append("\n")
    sqlBuilder
      .append("on conflict (")
      .append(upsertKeyColumns.mkString(","))
      .append(")")
      .append("\n")
    sqlBuilder.append(updateSetSql)

    sqlBuilder.append(" where (\n")
    val conditions = Lists.newArrayList[String]()
    for (colName <- updateColumns) {
      conditions.add(tableName + "." + colName + " != " + "excluded." + colName)
      conditions.add(
        "(" + tableName + "." + colName + " is null and excluded." + colName + " is not null)"
      )
    }
    sqlBuilder.append(StringUtils.join(conditions, "\n\tor "))
    sqlBuilder.append("\n)\n")

    sqlBuilder.toString
  }

  // The connection belongs to this write. TEMP, lock and publication share one transaction.
  def replace(conn: java.sql.Connection, df: DataFrame, table: String): Unit = {
    require(table.matches("""(?:"[^"]+"|[a-zA-Z_]\w*)(?:\.(?:"[^"]+"|[a-zA-Z_]\w*))?"""), "Expected a PostgreSQL table")
    require(
      df.schema.fields.forall(f =>
        Set("byte", "short", "integer", "long", "decimal", "float", "double", "string", "boolean", "date", "timestamp")
          .contains(f.dataType.typeName)
      ),
      "Unsupported JDBC overwrite type"
    )
    val cols = df.columns.map(name => "\"" + name.replace("\"", "\"\"") + "\"").mkString(",")
    val stage = "dt_stage_" + java.util.UUID.randomUUID().toString.replace("-", "")
    conn.setAutoCommit(false)
    val stmt = conn.createStatement()
    var publishing = false
    try {
      stmt.execute(s"LOCK TABLE $table IN SHARE ROW EXCLUSIVE MODE")
      stmt.execute(s"CREATE TEMP TABLE $stage (LIKE $table INCLUDING DEFAULTS INCLUDING CONSTRAINTS) ON COMMIT DROP")
      val copied = new CopyManager(conn.unwrap(classOf[BaseConnection])).copyIn(
        s"COPY $stage ($cols) FROM STDIN DELIMITER '${Constants.FIELD_DELIMITER}'",
        rowsToInputStream(df.toLocalIterator().asScala)
      )
      stmt.execute(s"TRUNCATE TABLE $table")
      val inserted = stmt.executeLargeUpdate(s"INSERT INTO $table ($cols) SELECT $cols FROM $stage")
      require(inserted == copied, "JDBC overwrite row count mismatch")
      publishing = true
      conn.commit()
    } catch {
      case error: Throwable =>
        try conn.rollback()
        catch { case failure: Throwable => error.addSuppressed(failure) }
        if (publishing) {
          throw new java.sql.SQLException(s"UNKNOWN commit for $table, stage=$stage; reconcile before retry", error)
        }
        throw error
    } finally {
      stmt.close()
    }
  }

  def copyIn(
      parameters: Map[String, String]
  )(df: DataFrame, table: String): Unit = {
    df.rdd.foreachPartition { rows =>
      val options = new JdbcOptionsInWrite(parameters)
      val dialect = JdbcDialects.get(options.url)
      val conn = dialect.createConnectionFactory(options)(-1)
      try {
        val cm = new CopyManager(conn.asInstanceOf[BaseConnection])
        val sql =
          s"COPY $table FROM STDIN DELIMITER '${Constants.FIELD_DELIMITER}' ";
        logInfo(s"copy from sql: $sql")
        val task = org.apache.spark.TaskContext.get()
        try {
          cm.copyIn(sql, rowsToInputStream(rows))
        } catch {
          case e: java.sql.SQLException =>
            throw new java.sql.SQLException(
              s"COPY partition=${task.partitionId()} attempt=${task.attemptNumber()} SQLState=${e.getSQLState}; verify other partitions before retry",
              e.getSQLState,
              e
            )
        }
        ()
      } finally {
        JdbcUtils.closeConnection(conn)
      }
    }
  }
}
