package es.dmr.uimp.realtime

import java.time.Instant
import java.util.HashMap

import es.dmr.uimp.common.InvoiceRules.Problems
import es.dmr.uimp.common.{InvoiceRules, Json}
import org.apache.kafka.clients.producer.{ProducerConfig, ProducerRecord}
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.mllib.clustering._
import org.apache.spark.rdd.RDD
import org.apache.spark.streaming._
import org.apache.spark.streaming.dstream.DStream
import org.apache.spark.streaming.kafka.KafkaUtils
import org.apache.spark.{HashPartitioner, SparkConf, SparkContext}

// Pipeline de streaming: lee compras de "purchases", reconstruye las facturas
// y escribe en facturas_erroneas, cancelaciones, anomalias_kmeans y anomalias_bisect_kmeans.
//
// Argumentos: modelKMeans thresholdKMeans modelBisect thresholdBisect zkQuorum group topics numThreads brokers
object InvoicePipeline {

  val TopicErrors = "facturas_erroneas"
  val TopicCancellations = "cancelaciones"
  val TopicKMeansAnomalies = "anomalias_kmeans"
  val TopicBisectAnomalies = "anomalias_bisect_kmeans"

  // Tiempos del pipeline. Se pueden cambiar sin recompilar con
  // --conf spark.invoices.<parametro>=<valor> (ver README)
  case class PipelineSettings(batchSeconds: Int, slaSeconds: Int, windowMinutes: Int, slideMinutes: Int) {
    require(batchSeconds > 0 && slaSeconds > 0 && windowMinutes > 0 && slideMinutes > 0, "Los parametros deben ser positivos")
    // Spark Streaming exige que ventana y deslizamiento sean multiplos del batch
    require((slideMinutes * 60) % batchSeconds == 0, "El deslizamiento debe ser multiplo del intervalo de batch")
    require((windowMinutes * 60) % batchSeconds == 0, "La ventana debe ser multiplo del intervalo de batch")
  }

  object PipelineSettings {
    def apply(conf: SparkConf): PipelineSettings = PipelineSettings(
      batchSeconds = conf.getInt("spark.invoices.batchSeconds", 20),
      slaSeconds = conf.getInt("spark.invoices.slaSeconds", 40),
      windowMinutes = conf.getInt("spark.invoices.cancellationWindowMinutes", 8),
      slideMinutes = conf.getInt("spark.invoices.cancellationSlideMinutes", 1))
  }

  def main(args: Array[String]) {
    require(args.length == 9,
      "Uso: InvoicePipeline <modelKMeans> <thresholdKMeans> <modelBisect> <thresholdBisect> " +
        "<zkQuorum> <group> <topics> <numThreads> <brokers>")
    val Array(modelFile, thresholdFile, modelFileBisect, thresholdFileBisect, zkQuorum, group, topics, numThreads, brokers) = args

    val sparkConf = new SparkConf().setAppName("InvoicePipeline")
    val sc = new SparkContext(sparkConf)
    sc.setLogLevel("WARN")
    val settings = PipelineSettings(sc.getConf)
    val ssc = new StreamingContext(sc, Seconds(settings.batchSeconds))

    // Necesario para updateStateByKey y para la ventana con funcion inversa
    ssc.checkpoint("./checkpoint")

    // Modelos y umbrales: se cargan una vez y se mandan a los ejecutores con broadcast
    val (kmeansModel, kmeansThreshold) = loadKMeansAndThreshold(sc, modelFile, thresholdFile)
    val (bisectModel, bisectThreshold) = loadBisectingKMeansAndThreshold(sc, modelFileBisect, thresholdFileBisect)
    val kmeansDetector = sc.broadcast(AnomalyDetector(kmeansModel, kmeansThreshold))
    val bisectDetector = sc.broadcast(AnomalyDetector(bisectModel, bisectThreshold))
    val brokersBroadcast = sc.broadcast(brokers)
    println(s"KMeans: k=${kmeansModel.k}, umbral=$kmeansThreshold | " +
      s"BisectingKMeans: k=${bisectModel.k}, umbral=$bisectThreshold | $settings")

    val purchasesFeed = connectToPurchases(ssc, zkQuorum, group, topics, numThreads)
    // se cachea porque lo usan tres ramas distintas
    val purchases = parsePurchases(purchasesFeed).cache()

    // 1) Lineas sin InvoiceNo: no se pueden asociar a ninguna factura, van directas a errores
    purchases.filter(!_.hasInvoiceNo)
      .map(purchase => ("sin_invoice_no", Json.obj(
        "invoiceNo" -> null, "problems" -> purchase.problems, "rawLine" -> purchase.rawLine)))
      .foreachRDD(publishToKafka(TopicErrors)(brokersBroadcast) _)

    // 2) Cancelaciones en los ultimos 8 minutos
    cancellationCounts(purchases, settings)
      .foreachRDD(publishToKafka(TopicCancellations)(brokersBroadcast) _)

    // 3) Facturas: estado por InvoiceNo, se emiten cuando vence el SLA
    val invoiceState = invoiceStates(purchases.filter(_.hasInvoiceNo), settings, sc.defaultParallelism).cache()
    val completed = invoiceState.filter(_.complete)

    // 3a) Facturas con algun problema
    completed.filter(!_.isValid)
      .map(invoice => (invoice.invoiceNo, invoice.toErrorJson))
      .foreachRDD(publishToKafka(TopicErrors)(brokersBroadcast) _)

    // 3b) Facturas correctas y no canceladas: se puntuan con los dos modelos (A/B testing)
    val scorable = completed.filter(invoice => invoice.isValid && !invoice.isCancellation)
    detectAnomalies(scorable, kmeansDetector)
      .foreachRDD(publishToKafka(TopicKMeansAnomalies)(brokersBroadcast) _)
    detectAnomalies(scorable, bisectDetector)
      .foreachRDD(publishToKafka(TopicBisectAnomalies)(brokersBroadcast) _)

    // Traza por batch para seguir la ejecucion: facturas abiertas y cerradas por tipo
    invoiceState.foreachRDD { (rdd, time) =>
      val summary = rdd.map { invoice =>
        if (!invoice.complete) "abiertas"
        else if (!invoice.isValid) "cerradas_erroneas"
        else if (invoice.isCancellation) "cerradas_canceladas"
        else "cerradas_puntuadas"
      }.countByValue()
      if (summary.nonEmpty)
        println(s"[${Instant.ofEpochMilli(time.milliseconds)}] facturas: " +
          summary.toSeq.sorted.map { case (kind, n) => s"$kind=$n" }.mkString(", "))
    }

    ssc.start()
    ssc.awaitTermination()
  }

  // El parser CSV no es serializable, asi que se crea uno por particion
  def parsePurchases(feed: DStream[(String, String)]): DStream[Purchase] =
    feed.mapPartitions { records =>
      val parser = Purchase.newParser()
      records.map { case (_, line) => Purchase.parse(parser, line) }
    }

  // Numero de facturas canceladas distintas en la ventana (8 min, cada minuto).
  // Se agrupa por InvoiceNo para que una cancelacion con varias lineas cuente una vez.
  // Con la funcion inversa Spark solo suma el batch que entra y resta el que sale,
  // y filterFunc quita las facturas que ya han salido de la ventana (contador a 0).
  def cancellationCounts(purchases: DStream[Purchase], settings: PipelineSettings): DStream[(String, String)] = {
    val window = Minutes(settings.windowMinutes)
    val slide = Minutes(settings.slideMinutes)

    purchases
      .filter(p => p.hasInvoiceNo && InvoiceRules.isCancellation(p.invoiceNo))
      .map(p => (p.invoiceNo, 1L))
      .reduceByKeyAndWindow(_ + _, _ - _, window, slide, filterFunc = (kv: (String, Long)) => kv._2 > 0)
      .count()
      .transform { (counts: RDD[Long], time: Time) =>
        counts.map { n =>
          (TopicCancellations, Json.obj(
            "windowStart" -> Instant.ofEpochMilli(time.milliseconds - window.milliseconds).toString,
            "windowEnd" -> Instant.ofEpochMilli(time.milliseconds).toString,
            "windowMinutes" -> settings.windowMinutes,
            "cancellations" -> n))
        }
      }
  }

  // Devuelve en cada batch todas las facturas del estado; las cerradas tienen complete = true.
  // El HashPartitioner fijo (rememberPartitioner = true) evita rebarajar el estado en cada batch.
  def invoiceStates(purchases: DStream[Purchase], settings: PipelineSettings, partitions: Int): DStream[Invoice] = {
    val slaMillis = settings.slaSeconds * 1000L
    purchases
      .map(purchase => (purchase.invoiceNo, purchase))
      .updateStateByKey(updateInvoice(slaMillis) _, new HashPartitioner(partitions), true, None)
      .map(_._2)
  }

  // Funcion de updateStateByKey (clave = InvoiceNo):
  //  - llegan lineas -> se agregan y lastUpdated = tiempo del batch
  //  - pasa mas del SLA sin lineas -> ya no pueden llegar mas, se marca complete y se emite
  //  - en el batch siguiente se devuelve None para que Spark la borre del estado
  // Si llegan lineas de una factura ya emitida (no deberia pasar con el SLA) se abre una
  // factura nueva marcada como erronea, para no puntuar una factura a medias.
  def updateInvoice(slaMillis: Long)(batchTime: Time, invoiceNo: String,
                                     newLines: Seq[Purchase], state: Option[Invoice]): Option[Invoice] = {
    val now = batchTime.milliseconds
    state match {
      case Some(invoice) if invoice.complete =>
        if (newLines.isEmpty) None
        else {
          val late = Invoice.empty(invoiceNo, now).addAll(newLines, now)
          Some(late.copy(problems = late.problems + Problems.LinesAfterClose))
        }
      case _ if newLines.nonEmpty =>
        Some(state.getOrElse(Invoice.empty(invoiceNo, now)).addAll(newLines, now))
      case Some(invoice) if now - invoice.lastUpdated > slaMillis =>
        Some(invoice.copy(complete = true))
      case unchanged =>
        unchanged
    }
  }

  // Devuelve (InvoiceNo, JSON) de las facturas que el detector considera anomalas
  def detectAnomalies(invoices: DStream[Invoice], detector: Broadcast[AnomalyDetector]): DStream[(String, String)] =
    invoices.flatMap { invoice =>
      val model = detector.value
      model.detect(invoice.features).map { case (cluster, distance) =>
        (invoice.invoiceNo, invoice.toAnomalyJson(model.name, cluster, distance, model.threshold))
      }
    }

  // Publica (clave, valor) en un topic. Se espera a que Kafka confirme los envios de la
  // particion (get) para que si falla, falle la tarea y Spark la reintente.
  def publishToKafka(topic: String)(kafkaBrokers: Broadcast[String])(rdd: RDD[(String, String)]): Unit = {
    rdd.foreachPartition(partition => {
      if (partition.nonEmpty) {
        val producer = KafkaSink.producer(kafkaBrokers.value)
        partition
          .map(record => producer.send(new ProducerRecord[String, String](topic, record._1, record._2)))
          .toList
          .foreach(_.get())
      }
    })
  }

  def kafkaConf(brokers: String): HashMap[String, Object] = {
    val props = new HashMap[String, Object]()
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers)
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer")
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer")
    props
  }

  def loadKMeansAndThreshold(sc: SparkContext, modelFile: String, thresholdFile: String): (KMeansModel, Double) =
    (KMeansModel.load(sc, modelFile), loadThreshold(sc, thresholdFile))

  def loadBisectingKMeansAndThreshold(sc: SparkContext, modelFile: String,
                                      thresholdFile: String): (BisectingKMeansModel, Double) =
    (BisectingKMeansModel.load(sc, modelFile), loadThreshold(sc, thresholdFile))

  private def loadThreshold(sc: SparkContext, thresholdFile: String): Double =
    sc.textFile(thresholdFile).map(_.trim).filter(_.nonEmpty).first().toDouble

  def connectToPurchases(ssc: StreamingContext, zkQuorum: String, group: String,
                         topics: String, numThreads: String): DStream[(String, String)] = {
    val topicMap = topics.split(",").map((_, numThreads.toInt)).toMap
    KafkaUtils.createStream(ssc, zkQuorum, group, topicMap)
  }

}
