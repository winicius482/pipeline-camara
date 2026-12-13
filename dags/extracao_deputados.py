import json
import time
from datetime import datetime, timedelta
from pathlib import Path

import requests
from airflow.sdk import dag, task

URL_BASE = "https://dadosabertos.camara.leg.br/api/v2"
PASTA_RAW = Path("/opt/airflow/data/raw")

LIMITE_DEPUTADOS = None      # para testes. Troque por None para extrair todos.
LIMITE_FALHAS = 0.1        # 10%


def paginar(url):
    """Percorre todas as páginas de um endpoint e devolve a lista com todos os itens."""
    todos = []
    while url:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        data = response.json()

        todos.extend(data["dados"])

        url = None
        for link in data["links"]:
            if link["rel"] == "next":
                url = link["href"]

        time.sleep(0.2)
    return todos


@dag(
    dag_id="extracao_deputados",
    schedule="0 6 * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    default_args={
        "retries": 3,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["camara", "extracao"],
)
def extracao_deputados():

    @task
    def extrair_deputados(ds=None):
        deputados = paginar(f"{URL_BASE}/deputados?itens=100")

        pasta = PASTA_RAW / "deputados" / f"dt={ds}"
        pasta.mkdir(parents=True, exist_ok=True)
        arquivo = pasta / "deputados.json"

        with open(arquivo, "w", encoding="utf-8") as f:
            json.dump(deputados, f, ensure_ascii=False, indent=2)

        print(f"{len(deputados)} deputados salvos em {arquivo}")
        return str(arquivo)

    @task
    def validar(caminho):
        with open(caminho, encoding="utf-8") as f:
            deputados = json.load(f)

        print(f"Arquivo {caminho} tem {len(deputados)} deputados")

        if len(deputados) == 0:
            raise ValueError(f"Nenhum deputado encontrado em {caminho}")

        return caminho

    @task
    def extrair_despesas(caminho_deputados, ds=None):
        ano = int(ds[:4])
        mes = int(ds[5:7])

        with open(caminho_deputados, encoding="utf-8") as f:
            deputados = json.load(f)

        ids = [d["id"] for d in deputados]
        if LIMITE_DEPUTADOS:
            ids = ids[:LIMITE_DEPUTADOS]

        pasta = PASTA_RAW / "despesas" / f"ano={ano}" / f"mes={mes:02d}"
        pasta.mkdir(parents=True, exist_ok=True)

        falhas = []
        total_despesas = 0

        for id_deputado in ids:
            # 1. monta a URL do deputado
            url = f"{URL_BASE}/deputados/{id_deputado}/despesas?ano={ano}&mes={mes}&itens=100"

            # 2. busca as despesas (se falhar, registra e pula para o próximo)
            try:
                despesas = paginar(url)
            except requests.RequestException as erro:
                print(f"FALHA no deputado {id_deputado}: {erro}")
                falhas.append(id_deputado)
                continue

            # 3. salva o arquivo do deputado
            arquivo = pasta / f"deputado_id={id_deputado}.json"
            with open(arquivo, "w", encoding="utf-8") as f:
                json.dump(despesas, f, ensure_ascii=False, indent=2)

            # 4. soma no total
            total_despesas += len(despesas)
            print(f"Deputado {id_deputado}: {len(despesas)} despesas salvas")

        print(f"Resumo: {len(ids) - len(falhas)} deputados ok, {len(falhas)} falhas, {total_despesas} despesas")
        print(f"Falhas: {falhas}")

        proporcao_falhas = len(falhas) / len(ids)
        if proporcao_falhas > LIMITE_FALHAS:
            raise RuntimeError(
                f"{len(falhas)} de {len(ids)} deputados falharam "
                f"({proporcao_falhas:.0%}). Limite é {LIMITE_FALHAS:.0%}."
            )

        return total_despesas

    caminho = extrair_deputados()
    caminho_validado = validar(caminho)
    extrair_despesas(caminho_validado)


extracao_deputados()