#!/bin/bash
# Entrena los dos modelos y guarda modelo + umbral:
#   KMeans          -> ./clustering        y ./threshold
#   BisectingKMeans -> ./clustering_bisect y ./threshold_bisect
# Ademas deja la tabla del metodo del codo en elbow_kmeans.csv y elbow_bisect.csv
#
# Uso: ./start_training.sh [fichero]   (por defecto ../resources/training.csv)
set -euo pipefail
cd "$(dirname "$0")"

TRAINING_FILE="${1:-../resources/training.csv}"
# Jar compilado con "sbt clean assembly". Si no existe (p. ej. sbt no funciona
# en la maquina), se usa la copia precompilada que se entrega en dist/
JAR=target/scala-2.11/anomalyDetection-assembly-1.0.jar
[ -f "$JAR" ] || JAR=dist/anomalyDetection-assembly-1.0.jar
MASTER="${SPARK_MASTER:-local[4]}"
LOG_OPTS="--driver-java-options -Dlog4j.configuration=file:log4j.properties"

if [ ! -f "$JAR" ]; then
  echo "No se encuentra el jar (ni en target/ ni en dist/). Compila con: sbt clean assembly" >&2
  exit 1
fi

echo "== Entrenando KMeans con $TRAINING_FILE"
spark-submit --class es.dmr.uimp.clustering.KMeansClusterInvoices --master "$MASTER" $LOG_OPTS "$JAR" \
  "$TRAINING_FILE" ./clustering ./threshold ./elbow_kmeans.csv

echo "== Entrenando BisectingKMeans con $TRAINING_FILE"
spark-submit --class es.dmr.uimp.clustering.BisectingKMeansClusterInvoices --master "$MASTER" $LOG_OPTS "$JAR" \
  "$TRAINING_FILE" ./clustering_bisect ./threshold_bisect ./elbow_bisect.csv

echo "== Hecho. Umbrales: KMeans=$(cat threshold) BisectingKMeans=$(cat threshold_bisect)"
