# Climate Holiday Data Lake

- A API gratuita do Open-Meteo possui limites de utilização.
  Execuções consecutivas do pipeline podem resultar no erro
  HTTP 429 (Too Many Requests). Nesse caso, deve-se aguardar
  a renovação da cota antes de reexecutar a tarefa.

## 1. Sobre o projeto

O Climate Holiday Data Lake é um projeto de Engenharia de Dados que integra informações sobre feriados nacionais brasileiros e condições meteorológicas históricas.

O objetivo é analisar a relação entre feriados e condições climáticas, identificando cenários potencialmente favoráveis ou desfavoráveis para atividades turísticas, comerciais e de lazer.

O projeto utiliza a arquitetura Medalhão, organizada nas camadas Bronze, Silver e Gold, com armazenamento de objetos, controle de metadados, processamento analítico e orquestração automatizada.

## 2. Tecnologias utilizadas

| Tecnologia | Finalidade |
|---|---|
| Python | Ingestão e processamento de dados |
| Docker | Conteinerização |
| Docker Compose | Gerenciamento da infraestrutura |
| Apache Airflow | Orquestração do pipeline |
| RustFS | Armazenamento de objetos compatível com S3 |
| PostgreSQL | Gerenciamento de metadados |
| DuckDB | Transformações e consultas analíticas |
| Parquet | Armazenamento de dados estruturados |
| BrasilAPI | Fonte de dados de feriados nacionais |
| Open-Meteo | Fonte de dados meteorológicos históricos |

## 3. Arquitetura do projeto

```mermaid
flowchart TD
    A[BrasilAPI] --> C[Ingestão Python]
    B[Open-Meteo] --> C
    C --> D[Bronze - JSON original]
    C --> P[PostgreSQL - Metadados]
    D --> E[Silver - Dados tratados]
    E --> F[Gold - Dados analíticos]
    F --> G[DuckDB - Consultas SQL]
    H[Apache Airflow] -. Orquestração .-> C
    H -. Orquestração .-> E
    H -. Orquestração .-> F
```

### Bronze

Responsável pelo armazenamento dos dados originais coletados das APIs, preservando o conteúdo recebido em formato JSON.

Durante a ingestão, são registrados no PostgreSQL os metadados referentes aos arquivos, suas origens, quantidade de registros, tamanho, hash MD5 e status das cargas.

### Silver

Responsável pelo tratamento, limpeza, padronização, tipagem e estruturação dos dados coletados na Bronze.

### Gold

Responsável pela integração dos dados de clima e feriados, construção do modelo analítico, classificação climática e geração de indicadores para análise.

## 4. Estrutura do projeto

```text
climate-holiday-datalake/
├── dags/
│   └── pipeline.py
├── docs/
│   └── dicionario_dados.md
├── notebooks/
│   └── analise_clima_feriados.ipynb
├── scripts/
│   └── executar_consultas.py
├── sql/
│   ├── analytics/
│   └── metadata/
│       └── init.sql
├── src/
│   ├── config.py
│   ├── ingestion/
│   │   ├── brasilapi.py
│   │   ├── openmeteo.py
│   │   └── pipeline.py
│   ├── metadata/
│   │   └── repository.py
│   ├── storage/
│   │   └── rustfs.py
│   └── transformations/
│       ├── conexao_duckdb.py
│       ├── silver.py
│       └── gold.py
├── .env.example
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
└── README.md
```

## 5. Pré-requisitos

- Git.
- Docker.
- Docker Compose.
- Docker Desktop com suporte a containers Linux, caso utilize Windows.
- Conexão com a internet para coleta dos dados e instalação das dependências.

Não é necessário instalar o Python localmente para executar o pipeline pelo Airflow.

## 6. Configuração e inicialização

### 6.1. Configurar as variáveis de ambiente

No PowerShell:

```powershell
Copy-Item .env.example .env
```

No Linux ou WSL:

```bash
cp .env.example .env
```

### 6.2. Construir e iniciar os containers

```bash
docker compose up -d --build
```

### 6.3. Verificar os serviços

```bash
docker compose ps
```

Os principais serviços são:

- airflow-scheduler
- airflow-webserver
- postgres
- rustfs

Os buckets Bronze, Silver e Gold são criados automaticamente pelo serviço de inicialização do RustFS.

## 7. Inicialização do banco de metadados

O PostgreSQL utiliza dois bancos distintos:

- `airflow`: armazenamento dos metadados operacionais do Apache Airflow.
- `datalake_metadata`: armazenamento dos metadados das cargas do Data Lake.

### 7.1. Criar o banco de metadados

Em uma instalação nova, execute:

```bash
docker compose exec postgres psql -U airflow -d airflow -c "CREATE DATABASE datalake_metadata;"
```

Caso o banco já exista, não é necessário criá-lo novamente.

### 7.2. Criar a tabela controle_cargas

No PowerShell:

```powershell
Get-Content -Raw .\sql\metadata\init.sql | docker compose exec -T postgres psql -U airflow -d datalake_metadata -v ON_ERROR_STOP=1
```

No Linux ou WSL:

```bash
docker compose exec -T postgres psql -U airflow -d datalake_metadata -v ON_ERROR_STOP=1 < sql/metadata/init.sql
```

### 7.3. Verificar a tabela

```bash
docker compose exec postgres psql -U airflow -d datalake_metadata
```

Dentro do PostgreSQL:

```sql
\dt
```

```sql
SELECT * FROM controle_cargas;
```

Para sair:

```sql
\q
```

## 8. Interfaces e credenciais de desenvolvimento

| Serviço | Endereço | Usuário | Senha |
|---|---|---|---|
| Apache Airflow | http://localhost:8080 | airflow | airflow |
| RustFS | http://localhost:9001 | rustfsadmin | rustfsadmin |
| PostgreSQL | localhost:15432 | airflow | airflow |

As credenciais apresentadas são destinadas exclusivamente ao ambiente de desenvolvimento local.

## 9. Executar o pipeline

### 9.1. Verificar a DAG

```bash
docker compose exec airflow-scheduler airflow dags list
```

Verificar possíveis erros de importação:

```bash
docker compose exec airflow-scheduler airflow dags list-import-errors
```

### 9.2. Executar pelo Airflow

1. Acesse http://localhost:8080.
2. Realize o login.
3. Localize a DAG `climate_holiday_datalake_pipeline`.
4. Ative a DAG.
5. Clique em Trigger DAG.
6. Acompanhe a execução das tarefas na interface.

O pipeline possui quatro tarefas:

```mermaid
flowchart LR
    A[ingest_brasilapi] --> C[transform_silver]
    B[ingest_openmeteo] --> C
    C --> D[transform_gold]
```

As duas tarefas de ingestão são independentes. A transformação Silver depende da conclusão das duas ingestões, enquanto a Gold depende da conclusão da Silver.

## 10. Validação dos dados

### 10.1. Armazenamento

Acesse o console do RustFS em http://localhost:9001 e verifique os buckets:

- `bronze`: arquivos originais.
- `silver`: dados tratados.
- `gold`: dados analíticos.

### 10.2. Metadados

Acesse o PostgreSQL:

```bash
docker compose exec postgres psql -U airflow -d datalake_metadata
```

Execute:

```sql
SELECT
    camada,
    fonte_origem,
    status,
    COUNT(*) AS total_cargas,
    SUM(quantidade_registros) AS total_registros
FROM controle_cargas
GROUP BY camada, fonte_origem, status;
```

Essa consulta permite acompanhar o histórico de cargas registradas.

## 11. Consultas analíticas

Para executar as consultas analíticas disponíveis no projeto:

```bash
docker compose exec airflow-scheduler python -m scripts.executar_consultas
```

As consultas estão disponíveis em `sql/analytics/` e contemplam:

1. Feriados com chuva forte.
2. Feriados quentes e ensolarados.
3. Cidades com mais feriados chuvosos.
4. Melhores meses para atividades externas.
5. Precipitação em feriados versus dias comuns.
6. Feriados prolongados com condições desfavoráveis.
7. Melhores destinos por feriado.
8. Previsibilidade climática nos feriados.
9. Probabilidade de condições favoráveis em feriados prolongados.

## 12. Documentação complementar

- [Dicionário de dados](docs/dicionario_dados.md)
- [Notebook de análise](notebooks/analise_clima_feriados.ipynb)
- [Consultas analíticas](sql/analytics/)

## 13. Comandos úteis

| Comando | Finalidade |
|---|---|
| `docker compose ps` | Verificar os serviços |
| `docker compose up -d` | Iniciar a infraestrutura |
| `docker compose up -d --build` | Reconstruir imagens e atualizar serviços |
| `docker compose logs` | Consultar logs |
| `docker compose stop` | Parar os containers |
| `docker compose down` | Rem