package es.dmr.uimp.realtime

import es.dmr.uimp.common.{InvoiceRules, Json}
import org.apache.spark.mllib.linalg.Vector

// Estado de una factura en updateStateByKey.
// No se guardan las lineas, solo los agregados (sumas, min, max...), asi el estado
// ocupa lo mismo tenga la factura 1 linea o 500.
// lastUpdated: tiempo del batch (ms) en el que llego la ultima linea.
// complete: vencio el SLA; se emite en este batch y se borra en el siguiente.
case class Invoice(invoiceNo: String,
                   customerId: String,
                   country: String,
                   hour: Int,
                   lines: Int,
                   invalidLines: Int,
                   sumUnitPrice: Double,
                   minUnitPrice: Double,
                   maxUnitPrice: Double,
                   numberItems: Long,
                   problems: Set[String],
                   firstSeen: Long,
                   lastUpdated: Long,
                   complete: Boolean = false) {

  def avgUnitPrice: Double = if (lines == 0) 0.0 else sumUnitPrice / lines

  def isCancellation: Boolean = InvoiceRules.isCancellation(invoiceNo)

  // es correcta si ninguna linea tiene problemas
  def isValid: Boolean = problems.isEmpty

  // mismo vector que en el entrenamiento
  def features: Vector =
    InvoiceRules.featureVector(avgUnitPrice, minUnitPrice, maxUnitPrice, hour, numberItems)

  def add(purchase: Purchase): Invoice = copy(
    customerId = Option(customerId).getOrElse(purchase.customerId),
    country = Option(country).getOrElse(purchase.country),
    // la hora de la factura es la menor hora valida de sus lineas
    hour = if (purchase.hour >= 0 && (hour < 0 || purchase.hour < hour)) purchase.hour else hour,
    lines = lines + 1,
    invalidLines = invalidLines + (if (purchase.isValid) 0 else 1),
    sumUnitPrice = sumUnitPrice + purchase.unitPrice,
    minUnitPrice = math.min(minUnitPrice, purchase.unitPrice),
    maxUnitPrice = math.max(maxUnitPrice, purchase.unitPrice),
    numberItems = numberItems + purchase.quantity,
    problems = problems ++ purchase.problems)

  def addAll(purchases: Seq[Purchase], batchTime: Long): Invoice =
    purchases.foldLeft(this)(_ add _).copy(lastUpdated = batchTime)

  // mensaje para facturas_erroneas
  def toErrorJson: String = Json.obj(
    "invoiceNo" -> invoiceNo,
    "customerId" -> customerId,
    "country" -> country,
    "cancellation" -> isCancellation,
    "lines" -> lines,
    "invalidLines" -> invalidLines,
    "problems" -> problems.toSeq.sorted)

  // mensaje para anomalias_kmeans / anomalias_bisect_kmeans
  def toAnomalyJson(model: String, cluster: Int, distance: Double, threshold: Double): String = Json.obj(
    "invoiceNo" -> invoiceNo,
    "customerId" -> customerId,
    "country" -> country,
    "model" -> model,
    "cluster" -> cluster,
    "distance" -> distance,
    "threshold" -> threshold,
    "avgUnitPrice" -> avgUnitPrice,
    "minUnitPrice" -> minUnitPrice,
    "maxUnitPrice" -> maxUnitPrice,
    "hour" -> hour,
    "numberItems" -> numberItems,
    "lines" -> lines)
}

object Invoice {

  def empty(invoiceNo: String, batchTime: Long): Invoice = Invoice(
    invoiceNo = invoiceNo,
    customerId = null,
    country = null,
    hour = -1,
    lines = 0,
    invalidLines = 0,
    sumUnitPrice = 0.0,
    minUnitPrice = Double.MaxValue,
    maxUnitPrice = Double.MinValue,
    numberItems = 0L,
    problems = Set.empty,
    firstSeen = batchTime,
    lastUpdated = batchTime)
}
