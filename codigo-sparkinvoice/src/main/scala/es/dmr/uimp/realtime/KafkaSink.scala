package es.dmr.uimp.realtime

import org.apache.kafka.clients.producer.KafkaProducer

import scala.collection.mutable

// En el esqueleto se creaba un KafkaProducer nuevo por particion en cada batch.
// Crearlo es caro (abre conexiones y arranca un hilo), y como es thread-safe se
// puede compartir: aqui se crea uno por ejecutor la primera vez que se usa y se
// reutiliza en todos los batches. Se cierra al parar la JVM.
object KafkaSink {

  private val producers = mutable.Map[String, KafkaProducer[String, String]]()

  def producer(brokers: String): KafkaProducer[String, String] = producers.synchronized {
    producers.getOrElseUpdate(brokers, {
      val producer = new KafkaProducer[String, String](InvoicePipeline.kafkaConf(brokers))
      sys.addShutdownHook(producer.close())
      producer
    })
  }
}
