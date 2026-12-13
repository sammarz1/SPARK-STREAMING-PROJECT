name := "anomalyDetection"

version := "1.0"

scalaVersion := "2.11.8"

val sparkVersion = "2.3.1"

scalacOptions ++= Seq("-deprecation", "-feature", "-unchecked")

libraryDependencies ++= Seq(
  // Spark se proporciona en tiempo de ejecucion por spark-submit
  "org.apache.spark" %% "spark-core" % sparkVersion % "provided",
  "org.apache.spark" %% "spark-sql" % sparkVersion % "provided",
  "org.apache.spark" %% "spark-streaming" % sparkVersion % "provided",
  "org.apache.spark" %% "spark-mllib" % sparkVersion % "provided",
  // Conector Kafka 0.8 (receptor basado en Zookeeper) + kafka-clients para los productores
  "org.apache.spark" %% "spark-streaming-kafka-0-8" % sparkVersion,
  "org.slf4j" % "slf4j-simple" % "1.7.2",
  // Misma version de univocity que trae Spark 2.3.1 (evita conflictos de clases)
  "com.univocity" % "univocity-parsers" % "2.5.9",
  // Tests unitarios de la logica de negocio
  "org.scalatest" %% "scalatest" % "3.0.5" % "test"
)

// Los tests no se ejecutan al generar el jar (se lanzan con "sbt test").
// Se usa la sintaxis "in" (no "/") para que el build funcione tambien con sbt 0.13.
test in assembly := {}

assemblyMergeStrategy in assembly := {
  case m if m.toLowerCase.endsWith("manifest.mf")          => MergeStrategy.discard
  case m if m.toLowerCase.matches("meta-inf.*\\.sf$")      => MergeStrategy.discard
  case "log4j.properties"                                  => MergeStrategy.discard
  case m if m.toLowerCase.startsWith("meta-inf/services/") => MergeStrategy.filterDistinctLines
  case "reference.conf"                                    => MergeStrategy.concat
  case _                                                   => MergeStrategy.first
}
