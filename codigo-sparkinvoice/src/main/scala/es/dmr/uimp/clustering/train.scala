package es.dmr.uimp.clustering

import org.apache.spark.mllib.clustering._
import org.apache.spark.mllib.linalg.{Vector, Vectors}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.SparkSession

// Entrenamiento de KMeans
// Uso: KMeansClusterInvoices <training.csv> <dirModelo> <ficheroUmbral> [elbow.csv]
object KMeansClusterInvoices {

  import Clustering._

  def main(args: Array[String]) {
    require(args.length >= 3, "Uso: KMeansClusterInvoices <training.csv> <dirModelo> <ficheroUmbral> [elbow.csv]")
    val Array(trainingFile, modelPath, thresholdFile) = args.take(3)
    val elbowFile = args.lift(3)

    // loadData usa la SparkSession, asi que se crea primero y se saca de ella el SparkContext
    val sc = SparkSession.builder.config(trainingConf("ClusterInvoices-KMeans")).getOrCreate().sparkContext
    sc.setLogLevel("WARN")

    val dataset = prepareDataset(sc, trainingFile)

    val model = trainModel(dataset, elbowFile)

    deleteIfExists(sc, modelPath)
    model.save(sc, modelPath)

    val threshold = computeThreshold(dataset.map(d => distToCentroid(d, model)))
    saveThreshold(threshold, thresholdFile)
    println(s"KMeans: k = ${model.k}, umbral = $threshold. Modelo en $modelPath, umbral en $thresholdFile")

    sc.stop()
  }

  // Entrena un modelo por cada k candidato y se queda con el que indica el codo
  def trainModel(data: RDD[Vector], elbowFile: Option[String] = None): KMeansModel = {
    val models = CandidateKs.map { k =>
      new KMeans()
        .setK(k)
        .setSeed(Seed)
        .run(data)
    }

    val costs = models.map(model => model.computeCost(data))

    val selected = elbowSelection(costs, ElbowRatio)
    reportCosts(CandidateKs, costs, selected, elbowFile)
    println("Selecting model: " + models(selected).k)
    models(selected)
  }

  // distancia euclidea al cuadrado al centroide de su cluster
  def distToCentroid(datum: Vector, model: KMeansModel): Double = {
    val centroid = model.clusterCenters(model.predict(datum))
    Vectors.sqdist(datum, centroid)
  }

}

// Entrenamiento de BisectingKMeans (rama B del A/B testing). Mismo proceso que KMeans.
// Uso: BisectingKMeansClusterInvoices <training.csv> <dirModelo> <ficheroUmbral> [elbow.csv]
object BisectingKMeansClusterInvoices {

  import Clustering._

  def main(args: Array[String]) {
    require(args.length >= 3, "Uso: BisectingKMeansClusterInvoices <training.csv> <dirModelo> <ficheroUmbral> [elbow.csv]")
    val Array(trainingFile, modelPath, thresholdFile) = args.take(3)
    val elbowFile = args.lift(3)

    val sc = SparkSession.builder.config(trainingConf("ClusterInvoices-BisectingKMeans")).getOrCreate().sparkContext
    sc.setLogLevel("WARN")

    val dataset = prepareDataset(sc, trainingFile)

    val model = trainModel(dataset, elbowFile)

    deleteIfExists(sc, modelPath)
    model.save(sc, modelPath)

    val threshold = computeThreshold(dataset.map(d => distToCentroid(d, model)))
    saveThreshold(threshold, thresholdFile)
    println(s"BisectingKMeans: k = ${model.k}, umbral = $threshold. Modelo en $modelPath, umbral en $thresholdFile")

    sc.stop()
  }

  // Ojo: BisectingKMeans puede devolver menos de k clusters si alguno no se puede dividir
  def trainModel(data: RDD[Vector], elbowFile: Option[String] = None): BisectingKMeansModel = {
    val models = CandidateKs.map { k =>
      new BisectingKMeans()
        .setK(k)
        .setSeed(Seed)
        .run(data)
    }

    val costs = models.map(model => model.computeCost(data))

    val selected = elbowSelection(costs, ElbowRatio)
    reportCosts(CandidateKs, costs, selected, elbowFile)
    println("Selecting model: " + models(selected).k)
    models(selected)
  }

  // predict devuelve el indice de la hoja, que coincide con el indice en clusterCenters
  def distToCentroid(datum: Vector, model: BisectingKMeansModel): Double = {
    val centroid = model.clusterCenters(model.predict(datum))
    Vectors.sqdist(datum, centroid)
  }

}
