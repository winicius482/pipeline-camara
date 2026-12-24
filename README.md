# Pipeline de dados da Câmara dos Deputados

Pipeline de engenharia de dados que extrai, todos os dias, os deputados federais e as despesas da cota parlamentar a partir da [API de Dados Abertos da Câmara dos Deputados](https://dadosabertos.camara.leg.br/swagger/api.html), guarda os dados brutos, trata e carrega tudo num banco **PostgreSQL** pronto para consultas em SQL. A orquestração é feita com **Apache Airflow**, e todo o ambiente roda localmente com **Docker**.

Projeto pessoal, construído passo a passo para praticar os fundamentos de engenharia de dados: consumo de APIs, orquestração, idempotência, tratamento de falhas, modelagem de dados e organização em camadas.

> **Status:** ✅ ETL completo funcionando (extração, transformação e carga). Próximas melhorias no [roadmap](#roadmap).

## Arquitetura

```
                          Airflow (Docker), todo dia às 6h
┌──────────────────────────────────────────────────────────────────────────┐
│                                                                          │
│                              ┌──► extrair_despesas ────┐                 │
│  extrair_deputados ──► validar                         ├──► carregar_despesas
│                              └──► carregar_deputados ──┘                 │
│                                                                          │
└──────┬──────────────────────────────────┬────────────────────────┬───────┘
       │                                  │                        │
       ▼                                  ▼                        ▼
 API da Câmara                     Camada raw (JSON)        PostgreSQL (data warehouse)
 /deputados                        data/raw/deputados/      tabelas deputados e despesas
 /deputados/{id}/despesas          data/raw/despesas/
```

<!-- Dica: adicione aqui um print do Graph da DAG no Airflow, por exemplo:
![Graph da DAG no Airflow](docs/img/graph.png) -->

## Tecnologias

- **Python**: extração com `requests` e transformação dos dados
- **Apache Airflow 3**: orquestração, agendamento, retries, dependências entre tasks e logs
- **PostgreSQL 16**: data warehouse da pipeline, separado do banco de metadados do Airflow
- **SQL**: modelagem das tabelas (chaves primárias e estrangeiras), upsert e consultas de análise
- **Docker e Docker Compose**: ambiente reproduzível, com Airflow e os dois bancos em containers
- **Git e GitHub**: versionamento

## O que a pipeline faz

1. **`extrair_deputados`**: percorre todas as páginas do endpoint `/deputados`, seguindo o link `next`, e salva o JSON bruto numa pasta particionada pela data da execução.
2. **`validar`**: confere se o arquivo tem dados. Se vier vazio, a task falha e a pipeline para, em vez de seguir com dados ruins.
3. **`extrair_despesas`**: para cada um dos 513 deputados, busca as despesas do mês e salva um arquivo por deputado.
4. **`carregar_deputados`**: traduz os campos da API para as colunas da tabela e grava os deputados no banco com *upsert*. Roda em paralelo com a extração das despesas.
5. **`carregar_despesas`**: espera as duas tasks anteriores, lê os arquivos do mês, trata os dados (nomes de colunas, datas, valores vazios) e grava as despesas no banco.

Resultado de uma execução completa: **513 deputados** e mais de **3 mil despesas** de dezembro de 2026, **sem falhas**, em cerca de **3 a 4 minutos**.

## Modelo de dados

```
deputados                              despesas
┌──────────────────────────┐           ┌──────────────────────────────┐
│ id  (PK, ID da API)      │◄──────────┤ id  (PK, gerado pelo banco)  │
│ nome                     │    1 : N  │ deputado_id  (FK)            │
│ sigla_partido            │           │ ano, mes                     │
│ sigla_uf                 │           │ tipo_despesa                 │
│ id_legislatura           │           │ data_documento               │
│ email                    │           │ valor_documento              │
│ url_foto                 │           │ valor_glosa, valor_liquido   │
│ carregado_em             │           │ nome_fornecedor              │
└──────────────────────────┘           │ cnpj_cpf_fornecedor          │
                                       │ url_documento, carregado_em  │
                                       └──────────────────────────────┘
```

O script de criação das tabelas está em [`sql/01_criar_tabelas.sql`](sql/01_criar_tabelas.sql).

**Exemplo de consulta:** total gasto por tipo de despesa no mês.

```sql
SELECT tipo_despesa,
       COUNT(*)           AS quantidade,
       SUM(valor_liquido) AS total
FROM despesas
GROUP BY tipo_despesa
ORDER BY total DESC;
```

## Decisões técnicas

**Extração**

- **Paginação pelo link `next`.** O código não supõe quantas páginas existem: segue o link `next` até ele sumir. Se a API mudar o total ou o limite por página, a extração continua funcionando.
- **Falhas isoladas por deputado.** Se a API falhar para um deputado, o erro é registrado e a extração segue com os outros.
- **Limite de falhas de 10%.** Falhas pontuais são toleradas, mas, se mais de 10% dos deputados falharem, a task falha. Assim, um problema real (como a API fora do ar) não passa em silêncio.
- **Respeito à API pública.** Pausa entre requisições, `timeout` em todas as chamadas e retries automáticos do Airflow (3 tentativas, com intervalo de 2 minutos).
- **Medir antes de otimizar.** O tempo de execução foi estimado com uma amostra pequena e confirmado com o volume real antes de considerar paralelismo.

**Camada raw**

- **Dados brutos preservados.** O JSON é salvo exatamente como veio da API, particionado por data (`dt=...`) ou por mês (`ano=.../mes=...`). Se a transformação tiver um erro, dá para reprocessar sem chamar a API de novo.
- **Data lógica em vez da data de hoje.** As partições usam a data lógica da execução do Airflow (`ds`). Reprocessar um dia antigo grava na partição daquele dia.
- **XCom só com valores pequenos.** As tasks trocam apenas o **caminho** dos arquivos e contagens, e não as listas de dados. O XCom fica no banco de metadados do Airflow e não foi feito para volumes grandes.

**Banco de dados**

- **Banco separado do Airflow.** Os dados ficam num PostgreSQL próprio (`postgres-dw`), e não no banco de metadados do Airflow. Um problema num lado não afeta o outro.
- **Chave natural nos deputados.** A tabela usa o ID da própria API como chave primária, o que permite reconhecer o mesmo deputado em execuções diferentes.
- **Chave substituta nas despesas.** Como as despesas não têm um identificador garantidamente único na API, o banco gera o ID (`BIGSERIAL`).
- **Chave estrangeira.** Toda despesa precisa apontar para um deputado existente. Por isso a DAG carrega os deputados antes das despesas.
- **Tipos escolhidos para o dado.** `NUMERIC(12,2)` para valores em dinheiro (exatos, sem erro de arredondamento) e texto para CNPJ/CPF (que pode começar com zero e não é usado em contas).
- **Idempotência na carga.**
  - Deputados: *upsert* com `INSERT ... ON CONFLICT (id) DO UPDATE`. Rodar de novo atualiza as linhas em vez de duplicar.
  - Despesas: o mês é **apagado e regravado** dentro de uma única transação. Se algo falhar no meio, nada é confirmado, e o banco nunca fica com o mês pela metade.
- **Credenciais fora do código.** A conexão do Airflow com o banco é configurada por variável de ambiente (`AIRFLOW_CONN_CAMARA_DW`), e as senhas ficam no arquivo `.env`, que não vai para o Git. As queries usam parâmetros (`%s`), nunca texto concatenado.

## Como rodar

**Pré-requisitos:** Docker Desktop (com pelo menos 4 GB de memória) e Git.

```bash
# 1. Clonar o repositório
git clone https://github.com/winicius482/pipeline-camara.git
cd pipeline-camara

# 2. Criar o arquivo .env (ele não vai para o Git), com este conteúdo:
#      AIRFLOW_UID=50000
#      JWT_SECRET=um_texto_longo_qualquer
#      DW_USER=dados
#      DW_PASSWORD=uma_senha

# 3. Criar as pastas usadas pelos volumes
mkdir dags logs plugins config data

# 4. Inicializar o Airflow (só na primeira vez)
docker compose up airflow-init

# 5. Subir os serviços
docker compose up -d
```

**6. Criar as tabelas** (só na primeira vez):

```bash
# Linux / macOS / Git Bash
docker compose exec -T postgres-dw psql -U dados -d camara < sql/01_criar_tabelas.sql
```

```powershell
# Windows PowerShell
Get-Content sql/01_criar_tabelas.sql | docker compose exec -T postgres-dw psql -U dados -d camara
```

**7. Rodar a pipeline:** acesse **http://localhost:8080** (usuário `airflow`, senha `airflow`), ative a DAG `extracao_deputados` e dispare uma execução.

**8. Consultar os dados:** conecte qualquer cliente SQL (como o DBeaver) em `localhost:5433`, banco `camara`, com o usuário e a senha do `.env`.

Para desligar: `docker compose down`. Os dados continuam salvos nos volumes do Docker.

## Estrutura

```
pipeline-camara/
├── dags/
│   ├── extracao_deputados.py   # DAG principal: extração, validação e carga
│   └── primeira_dag.py         # DAG de estudo
├── sql/
│   └── 01_criar_tabelas.sql    # modelo do banco (deputados e despesas)
├── docker-compose.yml          # Airflow + PostgreSQL de metadados + PostgreSQL de dados
├── paginacao.py                # scripts de estudo, usados antes da DAG
├── teste_despesas.py
└── testeapi.py
```

## Roadmap

- [x] Ambiente com Docker e Airflow
- [x] Extração de deputados com paginação
- [x] Camada raw particionada por data
- [x] Extração de despesas com tratamento de falhas
- [x] Banco PostgreSQL para os dados (data warehouse)
- [x] Modelagem das tabelas com chave primária e estrangeira
- [x] Transformação e carga idempotentes (upsert e regravação por mês)
- [ ] Reprocessar também o mês anterior (despesas publicadas com atraso)
- [ ] Checagens de qualidade (contagens, valores negativos, campos vazios)
- [ ] Consultas de análise em SQL
- [ ] Dashboard com Metabase
- [ ] Paralelismo com Dynamic Task Mapping
- [ ] API própria com FastAPI para expor os dados
- [ ] Novas fontes: Banco Central, IBGE e Portal da Transparência

## Fonte dos dados

Dados públicos da [Câmara dos Deputados](https://dadosabertos.camara.leg.br/), disponibilizados pela API de Dados Abertos.
