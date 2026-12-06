#!/bin/bash
# Simula el feed de compras: manda cada linea del fichero al topic "purchases".
# Uso: ./productiondata.sh [fichero]   (por defecto ../resources/production.csv)
set -euo pipefail
cd "$(dirname "$0")"

FILE="${1:-../resources/production.csv}"
JAR=target/scala-2.11/anomalyDetection-assembly-1.0.jar

if [ ! -f "$JAR" ]; then
  echo "No se encuentra $JAR. Compila antes con: sbt clean assembly" >&2
  exit 1
fi

java -classpath "$JAR" es.dmr.uimp.simulation.InvoiceDataProducer "$FILE" purchases "${BROKERS:-localhost:9092}"
