#!/bin/bash
# Crea (si no existen) el topic de entrada y los cuatro topics de salida del pipeline.
# Requiere kafka-topics.sh en el PATH y Kafka arrancado.
BROKERS="${BROKERS:-localhost:9092}"
for topic in purchases facturas_erroneas cancelaciones anomalias_kmeans anomalias_bisect_kmeans; do
  kafka-topics.sh --bootstrap-server "$BROKERS" --create --if-not-exists \
    --topic "$topic" --partitions 1 --replication-factor 1
done
kafka-topics.sh --bootstrap-server "$BROKERS" --list
