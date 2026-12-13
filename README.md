# Pipeline de dados da Câmara dos Deputados

Pipeline de engenharia de dados que extrai, todos os dias, os deputados federais e as despesas da cota parlamentar a partir da [API de Dados Abertos da Câmara dos Deputados](https://dadosabertos.camara.leg.br/swagger/api.html). A orquestração é feita com **Apache Airflow**, e tudo roda localmente com **Docker**.

Projeto pessoal de estudo, construído passo a passo para praticar os fundamentos de engenharia de dados: consumo de APIs, orquestração, idempotência, tratamento de falhas e organização de dados em camadas.

> **Status:** 🚧 em desenvolvimento. A extração está pronta; a carga em banco de dados é a próxima etapa (veja o [roadmap](#roadmap)).

## Arquitetura

```
                     Airflow (Docker), todo dia às 6h
┌────────────────────────────────────────────────────────────────────┐
│                                                                    │
│  extrair_deputados  ──►  validar  ──►  extrair_despesas            │
│  paginação da API        checagem      uma busca por deputado,      │
│                          de qualidade  com tratamento de falhas     │
│                                                                    │
└───────────┬──────────────────────────────────────┬─────────────────┘
            │                                      │
            ▼                                      ▼
  data/raw/deputados/                    data/raw/despesas/
    dt=AAAA-MM-DD/deputados.json           ano=AAAA/mes=MM/deputado_id=N.json
```

<!-- Dica: adicione aqui um print do Graph da DAG no Airflow, por exemplo:
![Graph da DAG no Airflow](docs/img/graph.png) -->

## Tecnologias

- **Python**: extração com `requests`
- **Apache Airflow 3**: orquestração, agendamento, retries e logs
- **Docker e Docker Compose**: ambiente reproduzível, com Airflow e PostgreSQL (metadados) em containers
- **Git**: versionamento

## O que a pipeline faz

1. **`extrair_deputados`**: percorre todas as páginas do endpoint `/deputados`, seguindo o link `next`, e salva o JSON bruto numa pasta particionada pela data da execução.
2. **`validar`**: confere se o arquivo tem dados. Se vier vazio, a task falha e a pipeline para, em vez de seguir com dados ruins.
3. **`extrair_despesas`**: para cada um dos 513 deputados, busca as despesas do mês e salva um arquivo por deputado.

Resultado de uma execução completa: **513 deputados, 0 falhas, cerca de 3 minutos**.

## Decisões técnicas

- **Paginação pelo link `next`.** O código não supõe quantas páginas existem: segue o link `next` até ele sumir. Se a API mudar o total ou o limite por página, a extração continua funcionando.
- **Idempotência.** Cada execução sobrescreve a sua partição (`dt=...` ou `ano=.../mes=...`). Rodar de novo, ou reprocessar um dia, não duplica dados.
- **Data lógica em vez da data de hoje.** As pastas usam a data lógica da execução do Airflow (`ds`). Reprocessar um dia antigo grava na pasta daquele dia, e não na de hoje.
- **XCom só com valores pequenos.** As tasks trocam apenas o **caminho** do arquivo, e não a lista de dados. O XCom fica no banco de metadados do Airflow e não foi feito para volumes grandes.
- **Falhas isoladas por deputado.** Se a API falhar para um deputado, o erro é registrado e a extração segue com os outros.
- **Limite de falhas de 10%.** Falhas pontuais são toleradas, mas, se mais de 10% dos deputados falharem, a task falha. Assim, um problema real (como a API fora do ar) não passa em silêncio.
- **Respeito à API pública.** Pausa entre requisições, `timeout` em todas as chamadas e retries automáticos do Airflow (3 tentativas, com intervalo de 2 minutos).
- **Um arquivo por deputado na camada raw.** Facilita o reprocessamento e a investigação. Na próxima etapa, esses arquivos serão consolidados em tabelas.

## Como rodar

**Pré-requisitos:** Docker Desktop (com pelo menos 4 GB de memória) e Git.

```bash
# 1. Clonar o repositório
git clone https://github.com/winicius482/pipeline-camara.git
cd pipeline-camara

# 2. Criar o arquivo .env (ele não vai para o Git)
#    Conteúdo:
#      AIRFLOW_UID=50000
#      JWT_SECRET=um_texto_longo_qualquer

# 3. Criar as pastas usadas pelos volumes
mkdir dags logs plugins config data

# 4. Inicializar o Airflow (só na primeira vez)
docker compose up airflow-init

# 5. Subir os serviços
docker compose up -d
```

Acesse **http://localhost:8080** (usuário `airflow`, senha `airflow`), ative a DAG `extracao_deputados` e dispare uma execução.

Para desligar: `docker compose down`.

## Estrutura

```
pipeline-camara/
├── dags/
│   ├── extracao_deputados.py   # DAG principal da pipeline
│   └── primeira_dag.py         # DAG de estudo
├── docker-compose.yml          # Airflow + PostgreSQL
├── paginacao.py                # scripts de estudo, usados antes da DAG
├── teste_api.py
└── teste_despesas.py
```

## Roadmap

- [x] Ambiente com Docker e Airflow
- [x] Extração de deputados com paginação
- [x] Camada raw particionada por data
- [x] Extração de despesas com tratamento de falhas
- [ ] Reprocessar o mês anterior (despesas publicadas com atraso)
- [ ] Banco PostgreSQL para os dados (data warehouse)
- [ ] Transformação e carga (limpeza, tipagem, tabelas)
- [ ] Consultas e análises em SQL
- [ ] Paralelismo com Dynamic Task Mapping
- [ ] Novas fontes: Banco Central, IBGE e Portal da Transparência

## Fonte dos dados

Dados públicos da [Câmara dos Deputados](https://dadosabertos.camara.leg.br/), disponibilizados pela API de Dados Abertos.
