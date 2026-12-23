import json
from datetime import date
from pathlib import Path

import requests

url = "https://dadosabertos.camara.leg.br/api/v2/deputados?itens=100"
todos_deputados = []

while url:
    resposta = requests.get(url, timeout=30)
    resposta.raise_for_status()
    corpo = resposta.json()

    # 1. Adiciona os deputados desta página na lista
    todos_deputados.extend(corpo["dados"])

    # 2. Procura o link "next". Se não achar, url continua None e o while para.
    url = None
    for link in corpo["links"]:
        if link["rel"] == "next":
            url = link["href"]

    print(f"Página lida. Total até agora: {len(todos_deputados)}")

print(f"Total de deputados: {len(todos_deputados)}")

# 3. Salva os dados brutos, numa pasta por data
hoje = date.today().isoformat()          # texto no formato "2026-12-12"
pasta = Path("data/raw/deputados") / f"dt={hoje}"

pasta.mkdir(parents=True, exist_ok=True)

arquivo = pasta / "deputados.json"

with open(arquivo, "w", encoding="utf-8") as f:
    json.dump(todos_deputados, f, ensure_ascii=False, indent=2)

print(f"Salvo em: {arquivo}")