
import json
import time
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer

# Configuracion
API_URL = "https://api.citybik.es/gbfs/2/bicing/station_status.json"
KAFKA_SERVER = "172.27.1.16:9092"
TOPIC = "bicing_estaciones"
INTERVALO_SEGUNDOS = 60


def confirmar_envio(record_metadata):
    """Muestra la particion y el offset asignados por Kafka."""
    print(
        f"CONFIRMADO | "
        f"Topic: {record_metadata.topic} | "
        f"Particion: {record_metadata.partition} | "
        f"Offset: {record_metadata.offset}"
    )


def enviar_estaciones(productor):
    print("\nConsultando API Citybikes...")

    respuesta = requests.get(API_URL, timeout=30)
    respuesta.raise_for_status()

    datos = respuesta.json()
    estaciones = datos["data"]["stations"]

    fecha_captura = datetime.now(timezone.utc).isoformat()

    print(f"Estaciones recibidas: {len(estaciones)}")

    enviados = 0

    for estacion in estaciones:
        station_id = estacion.get("station_id")

        if not station_id:
            continue

        mensaje = {
            "station_id": station_id,
            "num_bikes_available": estacion.get(
                "num_bikes_available", 0
            ),
            "num_docks_available": estacion.get(
                "num_docks_available", 0
            ),
            "last_reported": estacion.get("last_reported"),
            "is_installed": estacion.get("is_installed"),
            "is_renting": estacion.get("is_renting"),
            "is_returning": estacion.get("is_returning"),
            "fecha_captura_utc": fecha_captura
        }

        productor.send(
            TOPIC,
            key=station_id,
            value=mensaje
        ).add_callback(confirmar_envio).add_errback(
            lambda error: print("ERROR DE ENVIO:", error)
        )

        enviados += 1

    productor.flush()

    print(f"Total de mensajes enviados: {enviados}")
    print(f"Topic utilizado: {TOPIC}")


def main():
    productor = KafkaProducer(
        bootstrap_servers=KAFKA_SERVER,
        key_serializer=lambda clave: clave.encode("utf-8"),
        value_serializer=lambda valor: json.dumps(
            valor, ensure_ascii=False
        ).encode("utf-8"),
        acks="all",
        retries=5
    )

    print("PRODUCTOR CITYBIKES INICIADO")
    print(f"Broker Kafka: {KAFKA_SERVER}")
    print(f"Topic: {TOPIC}")

    try:
        while True:
            try:
                enviar_estaciones(productor)
            except requests.RequestException as error:
                print("ERROR CONSULTANDO LA API:", error)
            except Exception as error:
                print("ERROR EN EL PROCESAMIENTO:", error)

            print(
                f"\nProxima consulta en {INTERVALO_SEGUNDOS} segundos..."
            )
            time.sleep(INTERVALO_SEGUNDOS)

    except KeyboardInterrupt:
        print("\nProductor detenido por el usuario.")

    finally:
        productor.flush()
        productor.close()
        print("Conexion Kafka cerrada.")


if __name__ == "__main__":
    main()
