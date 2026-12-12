import json
from datetime import datetime, timedelta
from pathlib import Path

import requests
from airflow.sdk import dag, task

URL_DEPUTADOS = "https://dadosabertos.camara.leg.br/api/v2/deputados?itens=100"

# Caminho DENTRO do container. Pelo volume, ele aparece na pasta data/ do seu PC.
PASTA_RAW = Path("/opt/airflow/data/raw/deputados")


@dag(
    dag_id="extracao_deputados",
    schedule="0 6 * * *",            # todo dia às 6h
    start_date=datetime(2026, 12, 1),
    catchup=False,
    default_args={
        "retries": 3,                        # se falhar, tenta de novo até 3 vezes
        "retry_delay": timedelta(minutes=2), # esperando 2 minutos entre as tentativas
    },
    tags=["camara", "extracao"],
)
def extracao_deputados():

    @task
    def extrair_deputados(ds=None):
        url = URL_DEPUTADOS
        todos_deputados = []

        # PARTE 1: paginação (o mesmo código do paginacao.py)
        while url:
            resposta = requests.get(url, timeout=30)
            resposta.raise_for_status()
            corpo = resposta.json()

            todos_deputados.extend(corpo["dados"])

            url = None
            for link in corpo["links"]:
                if link["rel"] == "next":
                    url = link["href"]

            print(f"Página lida. Total até agora: {len(todos_deputados)}")

        pasta = PASTA_RAW / f"dt={ds}"
        pasta.mkdir(parents=True, exist_ok=True)
        arquivo = pasta / "deputados.json"

        with open(arquivo, "w", encoding="utf-8") as f:
            json.dump(todos_deputados, f, ensure_ascii=False, indent=2)

        print(f"{len(todos_deputados)} deputados salvos em {arquivo}")
        return str(arquivo)

    @task
    def validar(caminho):
        with open(caminho, encoding="utf-8") as f:
            deputados = json.load(f)

        print(f"Arquivo {caminho} tem {len(deputados)} deputados")

        # PARTE 2: checagem de qualidade, que falha se não veio nada
        if len(deputados) == 0:
            raise ValueError(f"Nenhum deputado encontrado em {caminho}")

    caminho = extrair_deputados()
    validar(caminho)


extracao_deputados()