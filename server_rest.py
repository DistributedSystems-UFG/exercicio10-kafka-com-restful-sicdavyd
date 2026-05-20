"""
Servidor REST — Consumidor Kafka + API Flask
Armazena leituras processadas no SQLite e expõe endpoints HTTP.
"""

import json
import sqlite3
import threading
from flask import Flask, jsonify, abort
from kafka import KafkaConsumer
from configuracoes import BROKER, TOPICO_TRATADO, ARQUIVO_DB, API_PORT

app = Flask(__name__)

COLUNAS = ('average', 'min_temp', 'max_temp', 'sample_count', 'timestamp')


# ── Banco ─────────────────────────────────────────────────────────────────────

def preparar_banco():
    with sqlite3.connect(ARQUIVO_DB) as con:
        con.execute('''
            CREATE TABLE IF NOT EXISTS leituras (
                id           INTEGER PRIMARY KEY AUTOINCREMENT,
                average      REAL    NOT NULL,
                min_temp     REAL    NOT NULL,
                max_temp     REAL    NOT NULL,
                sample_count INTEGER NOT NULL,
                timestamp    TEXT    NOT NULL
            )
        ''')
    print(f"[API] Banco pronto: {ARQUIVO_DB}")


def gravar(dado: dict):
    with sqlite3.connect(ARQUIVO_DB) as con:
        con.execute(
            'INSERT INTO leituras (average, min_temp, max_temp, sample_count, timestamp) '
            'VALUES (?, ?, ?, ?, ?)',
            (dado['average'], dado['min_temp'], dado['max_temp'],
             dado['sample_count'], dado['timestamp']),
        )


def linha_para_dict(linha: tuple) -> dict:
    return dict(zip(COLUNAS, linha))


# ── Endpoints ─────────────────────────────────────────────────────────────────

@app.route('/temperatura/recente', methods=['GET'])
def recente():
    with sqlite3.connect(ARQUIVO_DB) as con:
        cur = con.execute(
            'SELECT average, min_temp, max_temp, sample_count, timestamp '
            'FROM leituras ORDER BY id DESC LIMIT 1'
        )
        linha = cur.fetchone()

    if not linha:
        abort(404, description="Nenhum dado disponível.")

    print(f"[API] GET /temperatura/recente → {linha[0]}°C")
    return jsonify(linha_para_dict(linha))


@app.route('/temperatura/historico', methods=['GET'])
@app.route('/temperatura/historico/<int:n>', methods=['GET'])
def historico(n: int = 5):
    n = max(1, min(n, 100))
    with sqlite3.connect(ARQUIVO_DB) as con:
        cur = con.execute(
            'SELECT average, min_temp, max_temp, sample_count, timestamp '
            'FROM leituras ORDER BY id DESC LIMIT ?', (n,)
        )
        linhas = cur.fetchall()

    print(f"[API] GET /temperatura/historico/{n} → {len(linhas)} registros")
    return jsonify([linha_para_dict(r) for r in linhas])


@app.route('/temperatura/estatisticas', methods=['GET'])
def estatisticas():
    with sqlite3.connect(ARQUIVO_DB) as con:
        cur = con.execute(
            'SELECT AVG(average), MIN(min_temp), MAX(max_temp), COUNT(*) FROM leituras'
        )
        linha = cur.fetchone()

    if not linha or linha[3] == 0:
        abort(404, description="Sem dados suficientes.")

    print(f"[API] GET /temperatura/estatisticas → {linha[3]} registros")
    return jsonify({
        'media_geral':    round(linha[0], 2),
        'minima_global':  round(linha[1], 2),
        'maxima_global':  round(linha[2], 2),
        'total_registros': linha[3],
    })


@app.errorhandler(404)
def erro_nao_encontrado(e):
    return jsonify({'erro': str(e)}), 404


# ── Consumidor Kafka ──────────────────────────────────────────────────────────

def consumir_kafka():
    sub = KafkaConsumer(
        TOPICO_TRATADO,
        bootstrap_servers=[BROKER],
        value_deserializer=lambda v: json.loads(v.decode('utf-8')),
        auto_offset_reset='latest',
        group_id='grupo-api-rest',
    )
    print(f"[API] Aguardando mensagens em '{TOPICO_TRATADO}'...")
    for msg in sub:
        dado = msg.value
        gravar(dado)
        print(
            f"[API] Gravado → média: {dado['average']}°C | "
            f"n={dado['sample_count']} | {dado['timestamp']}"
        )


# ── Inicialização ─────────────────────────────────────────────────────────────

if __name__ == '__main__':
    preparar_banco()

    thread = threading.Thread(target=consumir_kafka, daemon=True)
    thread.start()

    print(f"[API] Rodando em http://localhost:{API_PORT}")
    print("  GET /temperatura/recente")
    print("  GET /temperatura/historico/<n>")
    print("  GET /temperatura/estatisticas\n")

    app.run(host='0.0.0.0', port=API_PORT, debug=False)
