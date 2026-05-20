"""
Cliente REST — consome a API de temperatura via HTTP.
"""

import requests
from configuracoes import API_HOST, API_PORT

BASE = f"http://{API_HOST}:{API_PORT}"
LINHA = '-' * 50


def secao(titulo: str):
    print(f"\n{LINHA}\n {titulo}\n{LINHA}")


def get_json(caminho: str) -> dict | list | None:
    try:
        resp = requests.get(f"{BASE}{caminho}", timeout=5)
        if resp.status_code == 200:
            return resp.json()
        print(f"  [ERRO {resp.status_code}] {resp.json().get('erro', '')}")
    except requests.ConnectionError:
        print("  [ERRO] Sem conexão com o servidor.")
    return None


def mostrar_leitura(d: dict, prefixo: str = '  '):
    print(f"{prefixo}Média:    {d['average']:.2f}°C")
    print(f"{prefixo}Mínima:   {d['min_temp']:.2f}°C")
    print(f"{prefixo}Máxima:   {d['max_temp']:.2f}°C")
    print(f"{prefixo}Amostras: {d['sample_count']}")
    print(f"{prefixo}Horário:  {d['timestamp'][:19]}")


def consultar_recente():
    secao("Leitura mais recente  →  GET /temperatura/recente")
    dado = get_json('/temperatura/recente')
    if dado:
        mostrar_leitura(dado)


def consultar_historico(n: int = 5):
    secao(f"Histórico ({n} itens)  →  GET /temperatura/historico/{n}")
    registros = get_json(f'/temperatura/historico/{n}')
    if registros is None:
        return
    if not registros:
        print("  Nenhum histórico disponível.")
        return
    for idx, d in enumerate(registros, start=1):
        print(
            f"  [{idx}] {d['timestamp'][:19]} | "
            f"média: {d['average']:.2f}°C | "
            f"min: {d['min_temp']:.2f}°C | "
            f"max: {d['max_temp']:.2f}°C | "
            f"n={d['sample_count']}"
        )


def consultar_estatisticas():
    secao("Estatísticas gerais  →  GET /temperatura/estatisticas")
    d = get_json('/temperatura/estatisticas')
    if d:
        print(f"  Média geral:      {d['media_geral']:.2f}°C")
        print(f"  Mínima registrada:{d['minima_global']:.2f}°C")
        print(f"  Máxima registrada:{d['maxima_global']:.2f}°C")
        print(f"  Total registros:  {d['total_registros']}")


def main():
    print(f"[CLIENTE] Conectando a {BASE}...")
    consultar_recente()
    consultar_historico(5)
    consultar_estatisticas()
    print("\n[CLIENTE] Concluído.\n")


if __name__ == '__main__':
    main()
