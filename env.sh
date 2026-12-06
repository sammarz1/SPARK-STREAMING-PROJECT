#!/bin/bash
# Entorno del proyecto: Java 8, Spark 2.3.1 (Scala 2.11), Kafka 2.8.2 (con Zookeeper) y sbt.
# Uso: source env.sh   (solo afecta a la terminal actual)
PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]:-$0}")" && pwd)"
TOOLS="$HOME/spark-streaming-tools"
export JAVA_HOME="$TOOLS/zulu8.98.0.201-ca-jdk8.0.514-macosx_aarch64/Contents/Home"
export SPARK_HOME="$TOOLS/spark-2.3.1-bin-hadoop2.7"
export KAFKA_HOME="$TOOLS/kafka_2.12-2.8.2"
export SPARK_LOCAL_IP=127.0.0.1
export PATH="$JAVA_HOME/bin:$SPARK_HOME/bin:$KAFKA_HOME/bin:$TOOLS/sbt/bin:$PATH"
echo "Entorno cargado: $(java -version 2>&1 | head -1)"
