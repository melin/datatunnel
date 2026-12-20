package com.superior.datatunnel.core

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.parser.{ParseException, ParserInterface}
import org.apache.spark.sql.catalyst.trees.Origin
import org.apache.spark.sql.types.StructType

private[core] trait ParserBridge extends ParserInterface {
  def delegate: ParserInterface

  override def parseRoutineParam(sqlText: String): StructType = delegate.parseRoutineParam(sqlText)

  protected def analysisError(command: String, e: AnalysisException): ParseException = {
    val position = Origin(e.line, e.startPosition)
    new ParseException(Option(command), position, e.getCondition, e.messageParameters, e.getQueryContext)
  }
}

private[core] object SparkLine {
  def check(version: String): Unit = {
    require(version.startsWith("4.1."), s"Expected Spark 4.1.x, found $version")
  }
}

// The extension grammar uses ANTLR 4.9.3. Only positions cross into Spark's 4.13 parser API.
private[core] object ParserSupport {
  import org.antlr.v4.runtime._
  import org.apache.spark.sql.catalyst.trees.CurrentOrigin

  private def position(ctx: ParserRuleContext): Origin =
    Origin(Some(ctx.start.getLine), Some(ctx.start.getCharPositionInLine))

  def withOrigin[T](ctx: ParserRuleContext)(f: => T): T = CurrentOrigin.withOrigin(position(ctx))(f)

  def syntax(message: String, ctx: ParserRuleContext): ParseException =
    new ParseException(None, position(ctx), "PARSE_SYNTAX_ERROR", Map("error" -> message, "hint" -> ""))

  val listener = new BaseErrorListener {
    override def syntaxError(
        recognizer: Recognizer[_, _],
        offendingSymbol: Any,
        line: Int,
        column: Int,
        message: String,
        error: RecognitionException
    ): Unit = throw new ParseException(
      None,
      Origin(Some(line), Some(column)),
      "PARSE_SYNTAX_ERROR",
      Map("error" -> message, "hint" -> "")
    )
  }
}
