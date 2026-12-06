package es.dmr.uimp.realtime

import com.univocity.parsers.csv.{CsvParser, CsvParserSettings}
import es.dmr.uimp.common.InvoiceRules
import es.dmr.uimp.common.InvoiceRules.Problems

import scala.util.{Failure, Success, Try}

// Una linea de compra que llega por Kafka, ya parseada.
// Si un campo numerico no se puede leer se deja a 0 / -1 y el motivo va en problems,
// de forma que la factura entera acabara en facturas_erroneas.
case class Purchase(invoiceNo: String,
                    stockCode: String,
                    quantity: Int,
                    invoiceDate: String,
                    hour: Int,
                    unitPrice: Double,
                    customerId: String,
                    country: String,
                    problems: Seq[String],
                    rawLine: String) {

  def isValid: Boolean = problems.isEmpty

  def hasInvoiceNo: Boolean = !InvoiceRules.isBlank(invoiceNo)
}

object Purchase {

  // Hace falta un parser CSV de verdad: hay descripciones con comas entre comillas,
  // p. ej. "ELEPHANT, BIRTHDAY CARD, ", y con split(",") salian mas de 8 campos.
  def newParser(): CsvParser = {
    val settings = new CsvParserSettings()
    settings.getFormat.setLineSeparator("\n")
    settings.setIgnoreLeadingWhitespaces(false)
    settings.setIgnoreTrailingWhitespaces(false)
    new CsvParser(settings)
  }

  // No lanza excepciones: si la linea esta mal se marca como malformada
  def parse(parser: CsvParser, line: String): Purchase =
    Try(parser.parseLine(line)) match {
      case Success(fields) if fields != null => fromFields(fields, line)
      case Success(_) => malformed(null, line)
      case Failure(_) => malformed(firstField(line), line)
    }

  def fromFields(fields: Array[String], rawLine: String): Purchase = {
    if (fields.length != InvoiceRules.NumberOfFields)
      return malformed(fields.headOption.orNull, rawLine)

    val Array(invoiceNo, stockCode, _, quantity, invoiceDate, unitPrice, customerId, country) = fields
    Purchase(
      invoiceNo = trimOrNull(invoiceNo),
      stockCode = trimOrNull(stockCode),
      quantity = InvoiceRules.parseInt(quantity).getOrElse(0),
      invoiceDate = trimOrNull(invoiceDate),
      hour = InvoiceRules.parseHour(invoiceDate).getOrElse(-1),
      unitPrice = InvoiceRules.parseDouble(unitPrice).getOrElse(0.0),
      customerId = trimOrNull(customerId),
      country = trimOrNull(country),
      problems = InvoiceRules.lineProblems(invoiceNo, quantity, invoiceDate, unitPrice, customerId),
      rawLine = rawLine)
  }

  private def malformed(invoiceNo: String, rawLine: String): Purchase =
    Purchase(trimOrNull(invoiceNo), null, 0, null, -1, 0.0, null, null, Seq(Problems.MalformedLine), rawLine)

  private def firstField(line: String): String =
    Option(line).map(_.split(",", -1).head).orNull

  private def trimOrNull(value: String): String =
    if (InvoiceRules.isBlank(value)) null else value.trim
}
