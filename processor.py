"""
Processador — Consumidor/Produtor Kafka
Agrega leituras brutas numa janela deslizante e publica estatísticas.
"""

import json
from collections import deque
from datetime import datetime, timedelta
from kafka import KafkaConsumer, KafkaProducer
from configuracoes import BROKER, TOPICO_BRUTO, TOPICO_TRATADO

TAMANHO_JANELA  = 120   # segundos
AMOSTRAS_MINIMAS = 2


def montar_consumidor() -> KafkaConsumer:
    return KafkaConsumer(
        TOPICO_BRUTO,
        bootstrap_servers=[BROKER],
        value_deserializer=lambda v: json.loads(v.decode('utf-8')),
        auto_offset_reset='latest',
        group_id='grupo-processador-rest',
    )


def montar_produtor() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=[BROKER],
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    )


def limpar_janela(janela: deque, referencia: datetime) -> None:
    corte = referencia - timedelta(seconds=TAMANHO_JANELA)
    while janela and janela[0][0] < corte:
        janela.popleft()


def agregar(janela: deque) -> dict:
    valores = [t for _, t in janela]
    return {
        'average':        round(sum(valores) / len(valores), 2),
        'min_temp':       round(min(valores), 2),
        'max_temp':       round(max(valores), 2),
        'sample_count':   len(valores),
        'window_seconds': TAMANHO_JANELA,
        'timestamp':      datetime.now().isoformat(),
    }


def rodar():
    consumidor = montar_consumidor()
    produtor   = montar_produtor()
    janela: deque = deque()

    print(f"[PROCESSADOR] Ativo.")
    print(f"[PROCESSADOR] {TOPICO_BRUTO} → {TOPICO_TRATADO}")
    print(f"[PROCESSADOR] Janela: {TAMANHO_JANELA}s | Mín. amostras: {AMOSTRAS_MINIMAS}\n")

    try:
        for msg in consumidor:
            dado = msg.value
            temp = dado['temperature']
            ts   = datetime.fromisoformat(dado['timestamp'])

            print(f"[PROCESSADOR] Recebido: {temp}°C às {ts.strftime('%H:%M:%S')}")

            janela.append((ts, temp))
            limpar_janela(janela, ts)

            if len(janela) >= AMOSTRAS_MINIMAS:
                resumo = agregar(janela)
                produtor.send(TOPICO_TRATADO, value=resumo)
                produtor.flush()
                print(
                    f"[PROCESSADOR] → média: {resumo['average']}°C | "
                    f"min: {resumo['min_temp']}°C | "
                    f"max: {resumo['max_temp']}°C | "
                    f"n={resumo['sample_count']}\n"
                )

    except KeyboardInterrupt:
        print("\n[PROCESSADOR] Interrompido.")
    finally:
        consumidor.close()
        produtor.close()


if __name__ == '__main__':
    rodar()
