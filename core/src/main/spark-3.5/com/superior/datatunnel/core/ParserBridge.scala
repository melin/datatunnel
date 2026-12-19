package com.superior.datatunnel.core

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.parser.{ParseException, ParserInterface}
import org.apache.spark.sql.catalyst.trees.Origin

private[core] trait ParserBridge extends ParserInterface {
  def delegate: ParserInterface

  protected def analysisError(command: String, e: AnalysisException): ParseException = {
    val position = Origin(e.line, e.startPosition)
    new ParseException(Option(command), e.message, position, position, e.errorClass, e.messageParameters)
  }
}

private[core] object SparkLine {
  def check(version: String): Unit = {
    require(version.startsWith("3.5."), s"Expected Spark 3.5.x, found $version")
  }
}

private[core] object ParserSupport {
  import org.antlr.v4.runtime.ParserRuleContext
  val listener = org.apache.spark.sql.catalyst.parser.ParseErrorListener
  def withOrigin[T](ctx: ParserRuleContext)(f: => T): T =
    org.apache.spark.sql.catalyst.parser.ParserUtils.withOrigin(ctx)(f)
  def syntax(message: String, ctx: ParserRuleContext): ParseException = new ParseException(message, ctx)
}
