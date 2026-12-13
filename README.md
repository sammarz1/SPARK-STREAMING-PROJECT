# Detección de facturas anómalas con Spark Streaming

Pipeline de Spark Streaming que lee compras del topic de Kafka `purchases`, reconstruye las facturas y publica en:

- `facturas_erroneas`: facturas con algún problema (cliente vacío, fecha ausente o inválida, etc.).
- `cancelaciones`: número de facturas canceladas en los últimos 8 minutos, actualizado cada minuto.
- `anomalias_kmeans` y `anomalias_bisect_kmeans`: facturas anómalas según cada modelo (A/B testing).

Los modelos se entrenan offline con `resources/training.csv`. El número de clusters se elige con el método elbow: el primer k con `error(k)/error(k-1) > 0.7`.

## Requisitos

Java 8, Spark 2.3.1 (Scala 2.11; el enunciado cita la 2.0.0, pero el esqueleto usa la 2.3.1 y se ha mantenido), sbt y Kafka 2.x con Zookeeper. `spark-submit`, `java` y los scripts de Kafka tienen que estar en el `PATH` (`env.sh` es un ejemplo de configuración).

### Entorno de pruebas y máquina virtual

El proyecto se ha probado en macOS (Apple Silicon) con Java 8, Spark 2.3.1, sbt 1.10.7 y Kafka 2.8.2; no se ha podido probar en la máquina virtual del curso. Para que funcione también con versiones más antiguas:

- **Jar precompilado:** `codigo-sparkinvoice/dist/anomalyDetection-assembly-1.0.jar`. Si `sbt clean assembly` falla (versión de sbt distinta, sin conexión para descargar dependencias...), los scripts usan automáticamente este jar cuando no existe el de `target/`. Solo necesita Java 8 y Spark 2.3.1.
- **sbt:** `build.sbt` usa la sintaxis `in` (compatible con sbt 0.13 y 1.x). Si la máquina tiene otra versión de sbt sin conexión a internet, basta con cambiar `sbt.version` en `project/build.properties` por la instalada.
- **Kafka:** `create_topics.sh` usa `--bootstrap-server` si la versión de Kafka lo admite (2.2 o superior) y, si no, `--zookeeper` (variable `ZOOKEEPER`, por defecto `localhost:2181`).

## Ejecución

Desde `codigo-sparkinvoice/`:

```bash
# 1. Compilar (opcional: si falla, se usa el jar de dist/)
sbt clean assembly

# 2. Arrancar Kafka y crear los topics
zookeeper-server-start.sh -daemon $KAFKA_HOME/config/zookeeper.properties
kafka-server-start.sh -daemon $KAFKA_HOME/config/server.properties
./create_topics.sh

# 3. Entrenar: genera ./clustering, ./threshold, ./clustering_bisect y ./threshold_bisect
#    (y la tabla del metodo del codo en elbow_kmeans.csv y elbow_bisect.csv)
./start_training.sh

# 4. Lanzar el pipeline (antes que el productor; comprueba que existen los modelos)
./start_pipeline.sh

# 5. En otra terminal, simular el feed de compras
./productiondata.sh
```

Para ver una salida:
```bash
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic cancelaciones
```

## Parámetros

- `start_training.sh` y `productiondata.sh` aceptan como argumento otro fichero CSV. Por defecto usan `../resources/training.csv` y `../resources/production.csv`.
- Variables de entorno de los scripts: `SPARK_MASTER` (`local[4]`), `ZOOKEEPER` (`localhost:2181`) y `BROKERS` (`localhost:9092`).
- Parámetros del pipeline, que se cambian sin recompilar con `SPARK_OPTS="--conf <propiedad>=<valor>" ./start_pipeline.sh`:

| Propiedad | Por defecto |
|---|---|
| `spark.invoices.batchSeconds` | 20 |
| `spark.invoices.slaSeconds` | 40 |
| `spark.invoices.cancellationWindowMinutes` | 8 |
| `spark.invoices.cancellationSlideMinutes` | 1 |

## Notas

- Los modelos se guardan con compresión gzip, porque el snappy de Spark 2.3.1 no funciona en macOS ARM.
- Los scripts de Kafka 2.x fallan si Kafka está instalado en una ruta con espacios.
- `target/`, `checkpoint/` y los modelos se generan al ejecutar y no están en git.
- Tests unitarios: `sbt test`.
- En [`resultados_ejecucion/`](resultados_ejecucion) están las salidas de una ejecución completa con `production.csv`.
