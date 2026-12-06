package es.dmr.uimp.common

import org.apache.spark.mllib.linalg.{Vector, Vectors}

import scala.collection.mutable.ArrayBuffer
import scala.util.Try

// Reglas que usan tanto el entrenamiento como el streaming. Estan en un solo sitio
// para que una factura se valide y se convierta en vector exactamente igual al
// entrenar que al puntuar.
object InvoiceRules {

  // InvoiceNo,StockCode,Description,Quantity,InvoiceDate,UnitPrice,CustomerID,Country
  val NumberOfFields = 8

  val CancellationPrefix = "C"

  // numerico, con "C" delante si es una cancelacion
  private val InvoiceNoPattern = """C?\d+""".r

  // M/d/yyyy H:mm, con meses, dias y horas de 1 o 2 cifras ("7/19/2011 12:19", "1/5/2011 9:05")
  private val InvoiceDatePattern = """(\d{1,2})/(\d{1,2})/(\d{4})\s+(\d{1,2}):(\d{2})""".r

  // Codigos de error que aparecen en el topic facturas_erroneas
  object Problems {
    val MalformedLine = "linea_malformada"
    val MissingInvoiceNo = "invoice_no_vacio"
    val InvalidInvoiceNo = "invoice_no_invalido"
    val MissingCustomerId = "customer_id_vacio"
    val MissingDate = "fecha_vacia"
    val InvalidDate = "fecha_invalida"
    val InvalidQuantity = "cantidad_invalida"
    val NonPositiveQuantity = "cantidad_no_positiva"
    val InvalidUnitPrice = "precio_invalido"
    val NegativeUnitPrice = "precio_negativo"
    val LinesAfterClose = "lineas_tras_cierre_sla"
  }

  def isBlank(value: String): Boolean = value == null || value.trim.isEmpty

  def isCancellation(invoiceNo: String): Boolean =
    !isBlank(invoiceNo) && invoiceNo.trim.startsWith(CancellationPrefix)

  // Hora del dia (0-23). El esqueleto usaba substring(10), que falla si mes y dia tienen
  // una cifra cada uno: "1/5/2011 12:19" daba 2 y "1/5/2011 9:05" daba -1.
  // Pasaba en ~26% de las lineas de training.csv. Con la regex vale para cualquier fecha.
  def parseHour(invoiceDate: String): Option[Int] =
    if (isBlank(invoiceDate)) None
    else invoiceDate.trim match {
      case InvoiceDatePattern(month, day, _, hour, minute)
        if month.toInt >= 1 && month.toInt <= 12 && day.toInt >= 1 && day.toInt <= 31 &&
          hour.toInt <= 23 && minute.toInt <= 59 => Some(hour.toInt)
      case _ => None
    }

  def parseInt(value: String): Option[Int] =
    if (isBlank(value)) None else Try(value.trim.toInt).toOption

  def parseDouble(value: String): Option[Double] =
    if (isBlank(value)) None else Try(value.trim.toDouble).toOption.filterNot(d => d.isNaN || d.isInfinite)

  // Lista de problemas de una linea (vacia si esta bien):
  //  - InvoiceNo, CustomerID y fecha obligatorios
  //  - fecha con formato M/d/yyyy H:mm
  //  - cantidad entera, y positiva salvo en cancelaciones (que llevan cantidades negativas)
  //  - precio numerico y no negativo (hay lineas con precio 0, se dejan pasar)
  def lineProblems(invoiceNo: String, quantity: String, invoiceDate: String,
                   unitPrice: String, customerId: String): Seq[String] = {
    val problems = ArrayBuffer[String]()

    if (isBlank(invoiceNo)) problems += Problems.MissingInvoiceNo
    else if (!InvoiceNoPattern.pattern.matcher(invoiceNo.trim).matches()) problems += Problems.InvalidInvoiceNo

    if (isBlank(customerId)) problems += Problems.MissingCustomerId

    if (isBlank(invoiceDate)) problems += Problems.MissingDate
    else if (parseHour(invoiceDate).isEmpty) problems += Problems.InvalidDate

    parseInt(quantity) match {
      case None => problems += Problems.InvalidQuantity
      case Some(q) if q <= 0 && !isCancellation(invoiceNo) => problems += Problems.NonPositiveQuantity
      case _ =>
    }

    parseDouble(unitPrice) match {
      case None => problems += Problems.InvalidUnitPrice
      case Some(p) if p < 0 => problems += Problems.NegativeUnitPrice
      case _ =>
    }

    problems
  }

  // Orden de las caracteristicas: precio medio, minimo, maximo, hora y numero de productos
  def featureVector(avgUnitPrice: Double, minUnitPrice: Double, maxUnitPrice: Double,
                    hour: Double, numberItems: Double): Vector =
    Vectors.dense(avgUnitPrice, minUnitPrice, maxUnitPrice, hour, numberItems)
}
