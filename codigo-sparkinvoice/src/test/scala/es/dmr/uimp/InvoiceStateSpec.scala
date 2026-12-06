package es.dmr.uimp

import es.dmr.uimp.common.InvoiceRules.Problems
import es.dmr.uimp.realtime.{Invoice, InvoicePipeline, Purchase}
import org.apache.spark.streaming.Time
import org.scalatest.FunSuite

class InvoiceStateSpec extends FunSuite {

  private val Sla = 40000L
  private val parser = Purchase.newParser()

  private def line(csv: String): Purchase = Purchase.parse(parser, csv)

  private def update(t: Long, lines: Seq[Purchase], state: Option[Invoice]): Option[Invoice] =
    InvoicePipeline.updateInvoice(Sla)(Time(t), "536365", lines, state)

  private val l1 = line("536365,85123A,WHITE HANGING HEART T-LIGHT HOLDER,6,12/1/2010 8:26,2.55,17850,United Kingdom")
  private val l2 = line("536365,71053,WHITE METAL LANTERN,6,12/1/2010 8:26,3.39,17850,United Kingdom")
  private val l3 = line("536365,84406B,CREAM CUPID HEARTS COAT HANGER,8,12/1/2010 8:26,2.75,17850,United Kingdom")

  test("el parser respeta las comillas con comas dentro de la descripcion") {
    val p = line("560538,21507,\"ELEPHANT, BIRTHDAY CARD, \",12,7/19/2011 12:19,0.42,16128,United Kingdom")
    assert(p.isValid)
    assert(p.quantity === 12 && p.unitPrice === 0.42 && p.hour === 12 && p.customerId === "16128")
  }

  test("una linea con un numero incorrecto de campos se marca como malformada") {
    val p = line("536365,85123A,6")
    assert(p.invoiceNo === "536365")
    assert(p.problems === Seq(Problems.MalformedLine))
  }

  test("las lineas se agregan en una factura con las caracteristicas correctas") {
    val invoice = update(20000, Seq(l1, l2, l3), None).get
    assert(invoice.lines === 3)
    assert(invoice.numberItems === 20)
    assert(invoice.minUnitPrice === 2.55 && invoice.maxUnitPrice === 3.39)
    assert(math.abs(invoice.avgUnitPrice - (2.55 + 3.39 + 2.75) / 3) < 1e-9)
    assert(invoice.hour === 8)
    assert(invoice.features.toArray.toSeq === Seq(invoice.avgUnitPrice, 2.55, 3.39, 8.0, 20.0))
    assert(!invoice.complete)
  }

  test("ciclo de vida: abierta -> completa tras el SLA -> eliminada del estado") {
    val s1 = update(20000, Seq(l1), None)                 // llega la primera linea
    val s2 = update(40000, Seq(l2), s1)                   // otra linea 20 s despues
    val s3 = update(60000, Nil, s2)                       // 20 s sin lineas: sigue abierta
    assert(!s3.get.complete)
    val s4 = update(80000, Nil, s3)                       // 40 s sin lineas: aun puede llegar una (SLA)
    assert(!s4.get.complete)
    val s5 = update(100000, Nil, s4)                      // 60 s > SLA: se emite
    assert(s5.get.complete && s5.get.lines === 2)
    assert(update(120000, Nil, s5).isEmpty)               // siguiente batch: se elimina
  }

  test("lineas que llegan tras emitir la factura generan una factura erronea") {
    val emitted = Some(update(20000, Seq(l1), None).get.copy(complete = true))
    val late = update(40000, Seq(l2), emitted).get
    assert(!late.isValid && late.problems.contains(Problems.LinesAfterClose))
    assert(!late.complete && late.lines === 1)
  }

  test("una factura con alguna linea erronea es invalida") {
    val bad = line("536366,22633,HAND WARMER UNION JACK,6,12/1/2010 8:28,1.85,,United Kingdom")
    val invoice = update(20000, Seq(l1, bad), None).get
    assert(!invoice.isValid)
    assert(invoice.invalidLines === 1 && invoice.problems === Set(Problems.MissingCustomerId))
  }
}
