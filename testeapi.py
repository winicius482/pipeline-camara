import requests

url = 'https://dadosabertos.camara.leg.br/api/v2/deputados?itens=5'
respostas = requests.get(url)

corpo = respostas.json()
deputados = corpo["dados"]

for deputado in deputados:
    print(deputado["nome"], "-", deputado["siglaPartido"], "-", deputado["siglaUf"])