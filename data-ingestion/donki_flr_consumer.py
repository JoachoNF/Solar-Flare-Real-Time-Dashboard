import os
import requests
import json
import time
from datetime import datetime, timedelta
from confluent_kafka import Producer
from dotenv import load_dotenv # Importa la librería


# Cargar variables de entorno (por ejemplo, desde un archivo .env)
# Si no usas python-dotenv, puedes simplemente asignar las variables directamente
load_dotenv()

# Configuración
API_KEY = os.getenv("NASA_API_KEY")
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "solar-flares")
POLL_INTERVAL_SECONDS = 10  # Intervalo de sondeo (5 minutos)
DONKI_FLR_URL = "https://api.nasa.gov/DONKI/FLR"


# Configuración del productor de Kafka
conf = {
    'bootstrap.servers': KAFKA_BROKER,
}
producer = Producer(conf)


def fetch_solar_flares(start_date: str, end_date: str) -> list:
    """
    Función para obtener los eventos de solar flares desde la API de DONKI.
    """
    params = {
        "startDate": start_date,
        "endDate": end_date,
        "api_key": API_KEY
    }
    try:
        response = requests.get(DONKI_FLR_URL, params=params)
        response.raise_for_status()  # Lanza una excepción para errores HTTP
        return response.json()
    except requests.exceptions.RequestException as e:
        print(f"Error al obtener datos de la API de DONKI: {e}")
        return []


def delivery_report(err, msg):
    """
    Función de callback para el productor de Kafka.
    Se llama en la finalización de la operación asíncrona de envío del mensaje.
    """
    if err is not None:
        print(f"Fallo en la entrega del mensaje a Kafka: {err}")
    else:
        print(f"Mensaje entregado a Kafka en el tópico {msg.topic()} [{msg.partition()}]")


def main():
    """
    Lógica principal para el sondeo de la API y el envío a Kafka.
    """
    # Establece la fecha de inicio del sondeo
    # Para la primera ejecución, usamos una fecha reciente (por ejemplo, 1 hora atrás)
    # En un entorno de producción, este valor debería persistirse.
    last_fetch_time = datetime.now() - timedelta(hours=1)

    while True:
        try:
            # Rango de fechas para la consulta
            end_time = datetime.now()
            start_time = last_fetch_time

            print(f"Buscando nuevos solar flares entre {start_time.isoformat()}Z y {end_time.isoformat()}Z")

            # Obtener los datos
            new_flares = fetch_solar_flares(
                start_time.isoformat(timespec='seconds'),
                end_time.isoformat(timespec='seconds')
            )

            if new_flares:
                print(f"Se encontraron {len(new_flares)} nuevos eventos.")
                for flare in new_flares:
                    flare_json = json.dumps(flare)
                    # Enviar el mensaje a Kafka
                    producer.poll(0)  # Maneja los callbacks asíncronos
                    producer.produce(KAFKA_TOPIC, key=None, value=flare_json.encode('utf-8'), callback=delivery_report)

                # Sincroniza el productor para asegurar que todos los mensajes se han enviado
                producer.flush()

            # Actualizar el último tiempo de sondeo
            last_fetch_time = end_time

        except Exception as e:
            print(f"Ocurrió un error inesperado: {e}")

        # Esperar antes de la siguiente consulta
        print(f"Esperando {POLL_INTERVAL_SECONDS} segundos...")
        time.sleep(POLL_INTERVAL_SECONDS)


if __name__ == "__main__":
    # Importante: para un entorno robusto, usar un gestor de estado para last_fetch_time
    # En este ejemplo, se usa una variable en memoria, lo que significa que el estado se pierde
    # si el script se detiene. Para el portafolio, puedes mencionar esta limitación y proponer
    # una solución (ej. almacenar la fecha en un archivo o base de datos).
    main()