package es.dmr.uimp.realtime

import es.dmr.uimp.clustering.{BisectingKMeansClusterInvoices, KMeansClusterInvoices}
import org.apache.spark.mllib.clustering.{BisectingKMeansModel, KMeansModel}
import org.apache.spark.mllib.linalg.Vector

// Modelo + umbral. KMeansModel y BisectingKMeansModel no tienen una interfaz comun,
// asi que se envuelven aqui para que las dos ramas del A/B testing usen el mismo codigo.
// La distancia es la misma funcion que se usa en el entrenamiento para calcular el umbral.
class AnomalyDetector(val name: String,
                      val threshold: Double,
                      cluster: Vector => Int,
                      distance: Vector => Double) extends Serializable {

  // Some((cluster, distancia)) si la factura es anomala, None si no
  def detect(features: Vector): Option[(Int, Double)] = {
    val dist = distance(features)
    if (dist > threshold) Some((cluster(features), dist)) else None
  }
}

object AnomalyDetector {

  def apply(model: KMeansModel, threshold: Double): AnomalyDetector =
    new AnomalyDetector("kmeans", threshold,
      v => model.predict(v), v => KMeansClusterInvoices.distToCentroid(v, model))

  def apply(model: BisectingKMeansModel, threshold: Double): AnomalyDetector =
    new AnomalyDetector("bisect_kmeans", threshold,
      v => model.predict(v), v => BisectingKMeansClusterInvoices.distToCentroid(v, model))
}
