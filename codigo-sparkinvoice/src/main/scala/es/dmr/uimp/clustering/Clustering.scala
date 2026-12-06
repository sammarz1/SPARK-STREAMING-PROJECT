package es.dmr.uimp.clustering

import java.io.{BufferedWriter, File, FileWriter}

import es.dmr.uimp.common.InvoiceRules
import org.apache.hadoop.fs.Path
import org.apache.spark.{SparkConf, SparkContext}
import org.apache.spark.mllib.linalg.Vector
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

// Funciones comunes a los dos entrenamientos (KMeans y BisectingKMeans)
object Clustering {

  // las 2000 facturas de entrenamiento mas lejanas a su centroide marcan el umbral
  val TrainingAnomalies = 2000

  // regla del codo del enunciado
  val ElbowRatio = 0.7

  val CandidateKs: Range = 1 to 20

  // semilla fija para que dos entrenamientos den el mismo k y el mismo umbral
  val Seed = 42L

  // Los modelos se guardan en Parquet con gzip: el snappy nativo de Spark 2.3.1
  // no existe para macOS ARM y model.save fallaba.
  def trainingConf(appName: String): SparkConf =
    new SparkConf()
      .setAppName(appName)
      .setIfMissing("spark.sql.parquet.compression.codec", "gzip")

  // Lee el CSV con todas las columnas como texto (sin inferSchema) para poder validarlas
  // con las mismas reglas que el streaming, y añade la hora, cantidad y precio ya
  // convertidos y el numero de problemas de cada linea.
  def loadData(sc: SparkContext, file: String): DataFrame = {
    val spark = SparkSession.builder.getOrCreate()

    val getHour = udf((date: String) => InvoiceRules.parseHour(date).getOrElse(-1).toDouble)
    val getQuantity = udf((quantity: String) => InvoiceRules.parseInt(quantity))
    val getUnitPrice = udf((price: String) => InvoiceRules.parseDouble(price))
    val countProblems = udf((invoiceNo: String, quantity: String, date: String, price: String, customer: String) =>
      InvoiceRules.lineProblems(invoiceNo, quantity, date, price, customer).size)

    spark.read
      .option("header", "true")
      .option("inferSchema", "false")
      .csv(file)
      .withColumn("Hour", getHour(col("InvoiceDate")))
      .withColumn("QuantityValue", getQuantity(col("Quantity")))
      .withColumn("UnitPriceValue", getUnitPrice(col("UnitPrice")))
      .withColumn("ProblemCount",
        countProblems(col("InvoiceNo"), col("Quantity"), col("InvoiceDate"), col("UnitPrice"), col("CustomerID")))
  }

  // Una fila por factura con sus caracteristicas (precio medio/min/max, hora, productos)
  // y el numero de lineas con problemas, que se usa luego para filtrar.
  def featurizeData(df: DataFrame): DataFrame = {
    df.groupBy("InvoiceNo")
      .agg(
        avg("UnitPriceValue").as("AvgUnitPrice"),
        min("UnitPriceValue").as("MinUnitPrice"),
        max("UnitPriceValue").as("MaxUnitPrice"),
        min("Hour").as("Time"),
        sum("QuantityValue").cast("long").as("NumberItems"),
        count(lit(1)).as("Lines"),
        sum(when(col("ProblemCount") > 0, 1).otherwise(0)).as("InvalidLines"),
        first("CustomerID", ignoreNulls = true).as("CustomerID"))
  }

  // Fuera cancelaciones y facturas con alguna linea erronea: en produccion esas facturas
  // no se puntuan (van a su propio topic), asi que no tiene sentido entrenar con ellas.
  def filterData(df: DataFrame): DataFrame = {
    df.filter(col("InvoiceNo").isNotNull)
      .filter(not(col("InvoiceNo").startsWith(InvoiceRules.CancellationPrefix)))
      .filter(col("InvalidLines") === 0)
  }

  def toDataset(df: DataFrame): RDD[Vector] = {
    df.select(
      col("AvgUnitPrice").cast("double"),
      col("MinUnitPrice").cast("double"),
      col("MaxUnitPrice").cast("double"),
      col("Time").cast("double"),
      col("NumberItems").cast("double"))
      .rdd
      .map(row => InvoiceRules.featureVector(
        row.getDouble(0), row.getDouble(1), row.getDouble(2), row.getDouble(3), row.getDouble(4)))
  }

  def prepareDataset(sc: SparkContext, file: String): RDD[Vector] = {
    val invoices = filterData(featurizeData(loadData(sc, file)))
    // Despues del groupBy quedan 200 particiones (spark.sql.shuffle.partitions) para unas
    // 9500 facturas. BisectingKMeans tardaba mas de 25 min por la cantidad de tareas
    // pequeñas; con coalesce + cache el entrenamiento completo baja a menos de un minuto.
    val dataset = toDataset(invoices).coalesce(sc.defaultParallelism).cache()
    println(s"Facturas validas para entrenamiento: ${dataset.count()}")
    println("Muestra (avg, min, max, hora, productos):")
    dataset.take(5).foreach(println)
    dataset
  }

  // Metodo del codo: indice del primer k con error(k)/error(k-1) > ratio.
  // costs(i) es el coste del modelo con k = i + 1. Si ninguno cumple, el ultimo.
  def elbowSelection(costs: Seq[Double], ratio: Double): Int = {
    require(costs.nonEmpty, "Se necesita al menos un coste para seleccionar el modelo")
    (1 until costs.size)
      .find(i => costs(i - 1) == 0.0 || costs(i) / costs(i - 1) > ratio)
      .getOrElse(costs.size - 1)
  }

  // Imprime la tabla k / coste / ratio y, si se pasa fichero, la guarda en CSV
  // (de ahi salen la grafica y la tabla del informe)
  def reportCosts(ks: Seq[Int], costs: Seq[Double], selectedIndex: Int, outputFile: Option[String]): Unit = {
    val rows = ks.indices.map { i =>
      val ratio = if (i == 0) Double.NaN else costs(i) / costs(i - 1)
      (ks(i), costs(i), ratio, i == selectedIndex)
    }
    println("k\tcoste\tratio")
    rows.foreach { case (k, cost, ratio, selected) =>
      println(f"$k%d\t$cost%.4e\t$ratio%.4f${if (selected) "\t<- seleccionado" else ""}")
    }
    outputFile.foreach { name =>
      val bw = new BufferedWriter(new FileWriter(new File(name)))
      try {
        bw.write("k,cost,ratio,selected\n")
        rows.foreach { case (k, cost, ratio, selected) =>
          bw.write(s"$k,$cost,${if (ratio.isNaN) "" else ratio.toString},$selected\n")
        }
      } finally bw.close()
    }
  }

  // Umbral = distancia de la factura numero 2000 mas alejada de su centroide.
  // En streaming es anomala si la distancia es estrictamente mayor.
  def computeThreshold(distances: RDD[Double]): Double =
    distances.top(TrainingAnomalies).last

  // model.save falla si el directorio ya existe, asi que se borra para poder reentrenar
  def deleteIfExists(sc: SparkContext, path: String): Unit = {
    val hadoopPath = new Path(path)
    val fs = hadoopPath.getFileSystem(sc.hadoopConfiguration)
    if (fs.exists(hadoopPath)) fs.delete(hadoopPath, true)
  }

  def saveThreshold(threshold: Double, fileName: String): Unit = {
    val file = new File(fileName)
    val bw = new BufferedWriter(new FileWriter(file))
    try bw.write(threshold.toString)
    finally bw.close()
  }

}
