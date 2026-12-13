#!/bin/bash
# Crea (si no existen) el topic de entrada y los cuatro topics de salida del pipeline.
# Requiere kafka-topics.sh en el PATH y Kafka arrancado.
#
# kafka-topics.sh --bootstrap-server solo existe desde Kafka 2.2. En versiones
# anteriores (p. ej. la de la maquina virtual) se usa --zookeeper automaticamente.
BROKERS="${BROKERS:-localhost:9092}"
ZOOKEEPER="${ZOOKEEPER:-localhost:2181}"

if kafka-topics.sh --help 2>&1 | grep -q -- "--bootstrap-server"; then
  CONNECTION=(--bootstrap-server "$BROKERS")
else
  CONNECTION=(--zookeeper "$ZOOKEEPER")
fi
echo "Usando kafka-topics.sh ${CONNECTION[*]}"

for topic in purchases facturas_erroneas cancelaciones anomalias_kmeans anomalias_bisect_kmeans; do
  kafka-topics.sh "${CONNECTION[@]}" --create --if-not-exists \
    --topic "$topic" --partitions 1 --replication-factor 1
done
kafka-topics.sh "${CONNECTION[@]}" --list
