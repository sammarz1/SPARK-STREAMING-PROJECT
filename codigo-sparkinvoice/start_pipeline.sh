#!/bin/bash
# Lanza el pipeline: lee de "purchases" y escribe en facturas_erroneas,
# cancelaciones, anomalias_kmeans y anomalias_bisect_kmeans.
# Hay que lanzarlo despues de start_training.sh y antes de productiondata.sh
#
# Variables de entorno opcionales:
#   SPARK_MASTER (local[4]), ZOOKEEPER (localhost:2181), BROKERS (localhost:9092)
#   SPARK_OPTS: opciones extra para spark-submit, p. ej.
#     SPARK_OPTS="--conf spark.invoices.slaSeconds=40 --conf spark.invoices.batchSeconds=20"
set -euo pipefail
cd "$(dirname "$0")"

# Jar compilado con "sbt clean assembly". Si no existe (p. ej. sbt no funciona
# en la maquina), se usa la copia precompilada que se entrega en dist/
JAR=target/scala-2.11/anomalyDetection-assembly-1.0.jar
[ -f "$JAR" ] || JAR=dist/anomalyDetection-assembly-1.0.jar

if [ ! -f "$JAR" ]; then
  echo "No se encuentra el jar (ni en target/ ni en dist/). Compila con: sbt clean assembly" >&2
  exit 1
fi
for f in clustering threshold clustering_bisect threshold_bisect; do
  if [ ! -e "$f" ]; then
    echo "Falta ./$f. Entrena antes los modelos con ./start_training.sh" >&2
    exit 1
  fi
done

spark-submit --class es.dmr.uimp.realtime.InvoicePipeline --master "${SPARK_MASTER:-local[4]}" \
  --driver-java-options "-Dlog4j.configuration=file:log4j.properties" ${SPARK_OPTS:-} \
  "$JAR" \
  ./clustering ./threshold ./clustering_bisect ./threshold_bisect \
  "${ZOOKEEPER:-localhost:2181}" pipeline purchases 2 "${BROKERS:-localhost:9092}"
