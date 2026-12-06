package es.dmr.uimp

import es.dmr.uimp.common.InvoiceRules
import es.dmr.uimp.common.InvoiceRules.Problems
import es.dmr.uimp.clustering.Clustering
import org.scalatest.FunSuite

class InvoiceRulesSpec extends FunSuite {

  test("parseHour extrae la hora con meses/dias/horas de uno o dos digitos") {
    assert(InvoiceRules.parseHour("7/19/2011 12:19") === Some(12))
    assert(InvoiceRules.parseHour("1/5/2011 9:05") === Some(9))   // el substring(10) del esqueleto fallaba aqui
    assert(InvoiceRules.parseHour("1/5/2011 12:19") === Some(12)) // y aqui devolvia 2 sin dar error
    assert(InvoiceRules.parseHour("12/1/2010 8:26") === Some(8))
  }

  test("parseHour rechaza fechas vacias o invalidas") {
    assert(InvoiceRules.parseHour(null).isEmpty)
    assert(InvoiceRules.parseHour("  ").isEmpty)
    assert(InvoiceRules.parseHour("2011-07-19 12:19").isEmpty)
    assert(InvoiceRules.parseHour("7/19/2011 25:19").isEmpty)
  }

  test("una linea correcta no tiene problemas") {
    assert(InvoiceRules.lineProblems("536365", "6", "12/1/2010 8:26", "2.55", "17850").isEmpty)
  }

  test("se detectan cliente vacio, fecha ausente, cantidad y precio invalidos") {
    assert(InvoiceRules.lineProblems("536365", "6", "12/1/2010 8:26", "2.55", "") === Seq(Problems.MissingCustomerId))
    assert(InvoiceRules.lineProblems("536365", "6", "", "2.55", "17850") === Seq(Problems.MissingDate))
    assert(InvoiceRules.lineProblems("536365", "x", "12/1/2010 8:26", "2.55", "17850") === Seq(Problems.InvalidQuantity))
    assert(InvoiceRules.lineProblems("536365", "0", "12/1/2010 8:26", "2.55", "17850") === Seq(Problems.NonPositiveQuantity))
    assert(InvoiceRules.lineProblems("536365", "1", "12/1/2010 8:26", "-1", "17850") === Seq(Problems.NegativeUnitPrice))
    assert(InvoiceRules.lineProblems("A563185", "1", "12/1/2010 8:26", "1", "17850") === Seq(Problems.InvalidInvoiceNo))
  }

  test("las cancelaciones admiten cantidades negativas") {
    assert(InvoiceRules.isCancellation("C536379"))
    assert(!InvoiceRules.isCancellation("536379"))
    assert(InvoiceRules.lineProblems("C536379", "-1", "12/1/2010 9:41", "27.5", "14527").isEmpty)
  }

  test("elbowSelection elige el primer k con error(k)/error(k-1) > 0.7") {
    // ratios: k2=0.5, k3=0.5, k4=0.8 -> k=4 (indice 3)
    assert(Clustering.elbowSelection(Seq(100.0, 50.0, 25.0, 20.0, 19.0), 0.7) === 3)
    // ningun ratio supera el limite -> ultimo modelo
    assert(Clustering.elbowSelection(Seq(100.0, 50.0, 25.0), 0.7) === 2)
    // un unico modelo
    assert(Clustering.elbowSelection(Seq(100.0), 0.7) === 0)
  }
}
