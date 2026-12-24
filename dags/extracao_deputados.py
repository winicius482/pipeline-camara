import json
import time
from datetime import datetime, timedelta
from pathlib import Path

import requests
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task

URL_BASE = "https://dadosabertos.camara.leg.br/api/v2"
PASTA_RAW = Path("/opt/airflow/data/raw")

LIMITE_DEPUTADOS = None    # para testes, use um número (ex.: 20). None = todos.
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

    @task
    def carregar_deputados(caminho_deputados):
        with open(caminho_deputados, encoding="utf-8") as f:
            deputados = json.load(f)

        # T: traduz cada deputado para uma tupla, na ordem das colunas da tabela
        linhas = [
            (
                d["id"],
                d["nome"],
                d["siglaPartido"],
                d["siglaUf"],
                d["idLegislatura"],
                d["email"],
                d["urlFoto"],
            )
            for d in deputados
        ]

        # L: grava no banco com upsert (insere ou atualiza)
        sql = """
            INSERT INTO deputados
                (id, nome, sigla_partido, sigla_uf, id_legislatura, email, url_foto)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (id) DO UPDATE SET
                nome           = EXCLUDED.nome,
                sigla_partido  = EXCLUDED.sigla_partido,
                sigla_uf       = EXCLUDED.sigla_uf,
                id_legislatura = EXCLUDED.id_legislatura,
                email          = EXCLUDED.email,
                url_foto       = EXCLUDED.url_foto,
                carregado_em   = NOW()
        """

        hook = PostgresHook(postgres_conn_id="camara_dw")
        conexao = hook.get_conn()
        with conexao.cursor() as cursor:
            cursor.executemany(sql, linhas)
        conexao.commit()
        conexao.close()

        print(f"{len(linhas)} deputados carregados no banco")
        return len(linhas)

    @task
    def carregar_despesas(total_extraido, deputados_carregados, ds=None):
        ano = int(ds[:4])
        mes = int(ds[5:7])
        pasta = PASTA_RAW / "despesas" / f"ano={ano}" / f"mes={mes:02d}"

        # T: lê os arquivos de todos os deputados e traduz cada despesa
        linhas = []
        for arquivo in pasta.glob("deputado_id=*.json"):
            deputado_id = int(arquivo.stem.split("=")[1])

            with open(arquivo, encoding="utf-8") as f:
                despesas = json.load(f)

            for d in despesas:
                data = d["dataDocumento"]
                linhas.append((
                    deputado_id,
                    d["ano"],
                    d["mes"],
                    d["tipoDespesa"],
                    d["tipoDocumento"],
                    data[:10] if data else None,
                    d["numDocumento"],
                    d["valorDocumento"],
                    d["valorGlosa"],
                    d["valorLiquido"],
                    d["nomeFornecedor"],
                    d["cnpjCpfFornecedor"],
                    d["urlDocumento"],
                ))

        # L: apaga o mês e regrava, na mesma transação
        sql_apagar = "DELETE FROM despesas WHERE ano = %s AND mes = %s"
        sql_inserir = """
            INSERT INTO despesas
                (deputado_id, ano, mes, tipo_despesa, tipo_documento, data_documento,
                 num_documento, valor_documento, valor_glosa, valor_liquido,
                 nome_fornecedor, cnpj_cpf_fornecedor, url_documento)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """

        hook = PostgresHook(postgres_conn_id="camara_dw")
        conexao = hook.get_conn()
        with conexao.cursor() as cursor:
            cursor.execute(sql_apagar, (ano, mes))
            cursor.executemany(sql_inserir, linhas)
        conexao.commit()
        conexao.close()

        print(f"{len(linhas)} despesas de {mes:02d}/{ano} carregadas no banco")
        return len(linhas)

    caminho = extrair_deputados()
    caminho_validado = validar(caminho)
    total_extraido = extrair_despesas(caminho_validado)
    deputados_carregados = carregar_deputados(caminho_validado)
    carregar_despesas(total_extraido, deputados_carregados)


extracao_deputados()