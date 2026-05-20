"""
Sensor simulado — Produtor Kafka
Publica leituras de temperatura no tópico de dados brutos a cada intervalo.
"""

import json
import time
import random
from datetime import datetime
from kafka import KafkaProducer
from configuracoes import BROKER, TOPICO_BRUTO

ID_SENSOR       = 'SENSOR-01'
TEMP_INICIAL    = 22.0
LIMITE_INFERIOR = 15.0
LIMITE_SUPERIOR = 35.0
ESPERA_SEGUNDOS = 1.0


def gerar_nova_temp(temp_atual: float) -> float:
    nova = round(temp_atual + random.uniform(-1.0, 1.0), 2)
    return max(LIMITE_INFERIOR, min(LIMITE_SUPERIOR, nova))


def montar_evento(temp: float) -> dict:
    return {
        'sensor_id':   ID_SENSOR,
        'temperature': temp,
        'unit':        'Celsius',
        'timestamp':   datetime.now().isoformat(),
    }


def rodar_sensor():
    pub = KafkaProducer(
        bootstrap_servers=[BROKER],
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        request_timeout_ms=5000,
        max_block_ms=5000,
    )

    print(f"[SENSOR] Ativo → tópico '{TOPICO_BRUTO}' | Broker: {BROKER}")

    temp_atual = TEMP_INICIAL
    try:
        while True:
            temp_anterior = temp_atual
            temp_atual    = gerar_nova_temp(temp_atual)
            variacao      = abs(temp_atual - temp_anterior)
            evento        = montar_evento(temp_atual)

            pub.send(TOPICO_BRUTO, value=evento)
            pub.flush()

            print(
                f"[SENSOR] {temp_atual}°C "
                f"(Δ {variacao:+.2f}°C) "
                f"às {evento['timestamp'][11:19]}"
            )
            time.sleep(ESPERA_SEGUNDOS)

    except KeyboardInterrupt:
        print("\n[SENSOR] Interrompido.")
    finally:
        pub.close()


if __name__ == '__main__':
    rodar_sensor()
