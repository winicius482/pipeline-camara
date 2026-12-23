import time
import json
from pathlib import Path
import requests


def paginar(url):
    """Percorre todas as páginas de um endpoint e devolve a lista com todos os itens."""
    todos = []
    while url:
        response = requests.get(url, timeout=30)   # 1. timeout DENTRO dos parênteses
        response.raise_for_status()                # 2. checa erro DENTRO do while, logo após a requisição
        data = response.json()

        todos.extend(data["dados"])

        url = None                                 # 4. links é uma LISTA: percorre com for
        for link in data["links"]:
            if link["rel"] == "next":
                url = link["href"]

        time.sleep(0.2)
    return todos


# Teste 1: a função deve continuar funcionando para os deputados
deputados = paginar("https://dadosabertos.camara.leg.br/api/v2/deputados?itens=100")
print(f"Deputados: {len(deputados)}")

ANO = 2026
MES = 11

ids = [d["id"] for d in deputados[:30]]
ids.append(999999999)   # id FALSO, de propósito, para simular uma falha

falhas = []
total_despesas = 0

for id_deputado in ids:
    url = f"https://dadosabertos.camara.leg.br/api/v2/deputados/{id_deputado}/despesas?ano={ANO}&mes={MES}&itens=100"

    try:
        despesas = paginar(url)
    except requests.RequestException as erro:
        print(f"FALHA no deputado {id_deputado}: {erro}")
        falhas.append(id_deputado)
        continue

    pasta = Path("data/raw/despesas") / f"ano={ANO}" / f"mes={MES:02d}"
    pasta.mkdir(parents=True, exist_ok=True)
    arquivo = pasta / f"deputado_id={id_deputado}.json"

    with open(arquivo, "w", encoding="utf-8") as f:
        json.dump(despesas, f, ensure_ascii=False, indent=2)

    
    total_despesas += len(despesas) 
    print(f"Deputado {id_deputado}: {len(despesas)} despesas salvas")

print(f"\nResumo: {len(ids) - len(falhas)} deputados ok, {len(falhas)} falhas, {total_despesas} despesas")
print(f"Falhas: {falhas}")

proporcao_falhas = len(falhas) / len(ids)

if proporcao_falhas > 0.1:
    raise RuntimeError(
        f"{len(falhas)} de {len(ids)} deputados falharam "
        f"({proporcao_falhas:.0%}). Limite é 10%."
    )