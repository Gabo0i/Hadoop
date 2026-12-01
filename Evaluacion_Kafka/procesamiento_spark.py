
# -*- coding: utf-8 -*-

import sys
import os
import json
from datetime import datetime
import os
import time

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, row_number, sum as spark_sum,
    count, when, lit, current_timestamp
)
from pyspark.sql.types import (
    StructType, StructField, StringType,
    IntegerType, LongType, BooleanType
)
from pyspark.sql.window import Window


# --------------------------------------------------
# CONFIGURACION
# --------------------------------------------------

TOPIC = "bicing_estaciones"
KAFKA_SERVERS = "kafka:9092"

RUTA_STREAM = "/tmp/bicing_stream"
RUTA_CHECKPOINT = "/tmp/checkpoint_bicing"
RUTA_INDICADORES = "/tmp/indicadores_bicing"


# --------------------------------------------------
# ESQUEMA JSON RECIBIDO DESDE KAFKA
# --------------------------------------------------

esquema = StructType([
    StructField("station_id", StringType(), True),
    StructField("num_bikes_available", IntegerType(), True),
    StructField("num_docks_available", IntegerType(), True),
    StructField("last_reported", LongType(), True),
    StructField("is_installed", BooleanType(), True),
    StructField("is_renting", BooleanType(), True),
    StructField("is_returning", BooleanType(), True),
    StructField("fecha_captura_utc", StringType(), True)
])


# --------------------------------------------------
# SESION SPARK
# --------------------------------------------------

spark = SparkSession.builder \
    .appName("Bicing_Citybikes_Structured_Streaming") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")


# --------------------------------------------------
# MODO STREAMING: KAFKA -> ARCHIVOS JSON
# --------------------------------------------------

def ejecutar_streaming():

    print("INICIANDO SPARK STRUCTURED STREAMING")
    print("Topic:", TOPIC)

    kafka_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_SERVERS) \
        .option("subscribe", TOPIC) \
        .option("startingOffsets", "earliest") \
        .load()

    mensajes = kafka_df.select(
        from_json(
            col("value").cast("string"),
            esquema
        ).alias("datos")
    ).select("datos.*")

    validos = mensajes.filter(
        col("station_id").isNotNull()
    )

    consulta = validos.writeStream \
        .format("json") \
        .outputMode("append") \
        .option("path", RUTA_STREAM) \
        .option("checkpointLocation", RUTA_CHECKPOINT) \
        .option("truncate", "false") \
        .start()

    print("Streaming activo.")
    print("Guardando registros en:", RUTA_STREAM)
    print("Presiona CTRL+C para detener.")

    consulta.awaitTermination()


# --------------------------------------------------
# MODO INDICADORES: ULTIMA OBSERVACION POR ESTACION
# --------------------------------------------------

def calcular_indicadores():

    print("CALCULANDO INDICADORES DE BICING")

    if not os.path.exists(RUTA_STREAM):
        raise Exception(
            "No existe la carpeta de datos. "
            "Ejecuta primero el modo streaming."
        )

    datos = spark.read.json(RUTA_STREAM)

    # Descartar registros sin identificador o datos numericos
    datos = datos.filter(
        col("station_id").isNotNull() &
        col("num_bikes_available").isNotNull() &
        col("num_docks_available").isNotNull()
    )

    # Ordenar por fecha de reporte y captura.
    # Cada estacion conservara su observacion mas reciente.
    ventana = Window.partitionBy("station_id").orderBy(
        col("last_reported").desc_nulls_last(),
        col("fecha_captura_utc").desc_nulls_last()
    )

    ultimos = datos.withColumn(
        "fila",
        row_number().over(ventana)
    ).filter(
        col("fila") == 1
    ).drop("fila")

    totales = ultimos.agg(
        count("*").alias("cantidad_estaciones"),
        spark_sum("num_bikes_available").alias(
            "total_bicicletas_disponibles"
        ),
        spark_sum("num_docks_available").alias(
            "total_espacios_libres"
        )
    ).collect()[0]

    estaciones = int(totales["cantidad_estaciones"] or 0)
    bicicletas = int(
        totales["total_bicicletas_disponibles"] or 0
    )
    espacios = int(totales["total_espacios_libres"] or 0)

    capacidad = bicicletas + espacios

    ocupacion = (
        bicicletas / float(capacidad) * 100
        if capacidad > 0 else 0.0
    )

    os.environ["TZ"] = "America/Santiago"
    if hasattr(time, "tzset"):
        time.tzset()
    fecha_calculo = datetime.now().strftime(
        "%d/%m/%Y %H:%M:%S"
    )

    resultado = {
        "fecha_hora_calculo_chile": fecha_calculo,
        "cantidad_estaciones": estaciones,
        "total_bicicletas_disponibles": bicicletas,
        "total_espacios_libres": espacios,
        "porcentaje_ocupacion": round(ocupacion, 2)
    }

    print("\n========== INDICADORES BICING ==========")
    print(json.dumps(resultado, indent=4, ensure_ascii=False))
    print("========================================")

    salida = spark.sparkContext.parallelize(
        [json.dumps(resultado, ensure_ascii=False)]
    )

    salida.coalesce(1).saveAsTextFile(RUTA_INDICADORES)

    print("Indicadores guardados en:", RUTA_INDICADORES)


# --------------------------------------------------
# EJECUCION
# --------------------------------------------------

if len(sys.argv) < 2:
    print("Uso:")
    print("  procesamiento_spark.py streaming")
    print("  procesamiento_spark.py indicadores")
    sys.exit(1)

modo = sys.argv[1].lower()

if modo == "streaming":
    ejecutar_streaming()

elif modo == "indicadores":
    calcular_indicadores()

else:
    print("Modo no reconocido:", modo)
    sys.exit(1)

spark.stop()
