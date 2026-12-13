#!/bin/bash
# Simula el feed de compras: manda cada linea del fichero al topic "purchases".
# Uso: ./productiondata.sh [fichero]   (por defecto ../resources/production.csv)
set -euo pipefail
cd "$(dirname "$0")"

FILE="${1:-../resources/production.csv}"
# Jar compilado con "sbt clean assembly". Si no existe (p. ej. sbt no funciona
# en la maquina), se usa la copia precompilada que se entrega en dist/
JAR=target/scala-2.11/anomalyDetection-assembly-1.0.jar
[ -f "$JAR" ] || JAR=dist/anomalyDetection-assembly-1.0.jar

if [ ! -f "$JAR" ]; then
  echo "No se encuentra el jar (ni en target/ ni en dist/). Compila con: sbt clean assembly" >&2
  exit 1
fi

java -classpath "$JAR" es.dmr.uimp.simulation.InvoiceDataProducer "$FILE" purchases "${BROKERS:-localhost:9092}"
