import time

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

# Teste 2: a mesma função, agora para as despesas dos 3 primeiros deputados
for deputado in deputados[:3]:
    id_deputado = deputado["id"]
    url = f"https://dadosabertos.camara.leg.br/api/v2/deputados/{id_deputado}/despesas?ano=2026&mes=11&itens=100"
    despesas = paginar(url)
    print(f"{deputado['nome']}: {len(despesas)} despesas")