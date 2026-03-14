# E-Commerce Data Pipeline: ETL com PySpark, Airflow e PostgreSQL

## 📌 Visão Geral do Projeto
Este projeto consiste em um pipeline de Engenharia de Dados de ponta a ponta (End-to-End) que simula o ecossistema de um E-commerce. O objetivo é extrair dados transacionais brutos, aplicar regras de qualidade e limpeza, enriquecer as informações através de cruzamentos (joins) e carregar o resultado em um banco de dados relacional para consumo analítico (Data Warehouse/BI).
Toda a infraestrutura é conteinerizada usando Docker, garantindo reprodutibilidade e isolamento de dependências.

## 🏗️ Arquitetura e Fluxo de Dados
O pipeline opera no modelo de Carga Incremental, orquestrado diariamente pelo Apache Airflow, seguindo os passos:

1. Extract (Geração de Dados): Um script Python utiliza a biblioteca Faker para gerar dados sintéticos de vendas (JSON), clientes e produtos (CSV), salvando-os na landing zone com timestamps no nome do arquivo.

2. Transform (Processamento Distribuído): O PySpark lê os arquivos novos, remove registros inválidos (ex: IDs nulos, valores negativos), padroniza formatos de data e realiza o join entre as tabelas fato e dimensão.

3. Load (Armazenamento): O DataFrame resultante é ingerido em uma tabela do PostgreSQL via driver JDBC no modo append (preservando o histórico).

4. Archive (Governança): Após o processamento bem-sucedido, os arquivos brutos são movidos da pasta landing para a pasta archive, preparando o ambiente para o lote do dia seguinte.

## 🛠️ Stack Tecnológica
- Orquestração: Apache Airflow (utilizando BashOperator para isolamento de memória do Spark)

- Processamento: Apache Spark (PySpark)

- Armazenamento / Data Warehouse: PostgreSQL

- Linguagem: Python

- Testes / Data Quality: Pytest

- Infraestrutura: Docker & Docker Compose

## 📁 Estrutura do Repositório

```text
pipeline_sales_data_modeling/
├── dags/
│   ├── ecommerce_dag.py          # Script de orquestração do Airflow
│   ├── generate_data.py          # Script gerador de dados mockados (Faker)
│   └── transform_sales_data.py   # Script de ETL com PySpark e JDBC
├── data/
│   ├── archive/                  # Arquivos já processados (Backup)
│   └── landing/                  # Landing Zone (Arquivos aguardando processamento)
├── tests/
│   └── test_transform.py         # Testes unitários do PySpark
├── docker-compose.yaml           # Definição da infraestrutura (Airflow + Postgres)
└── README.md
```

## 🚀 Como Executar o Projeto Localmente
**Pré-requisitos:**
- Docker e Docker Compose instalados.

- Git instalado.

- (Para usuários Windows) WSL2 configurado.

**Passo a Passo**
1. Clone o repositório e ajuste as permissões:
Para evitar problemas de permissão entre o host e os containers Docker, libere o acesso à pasta de dados:

```bash
git clone https://github.com/SEU_USUARIO/pipeline_sales_data_modeling.git
cd pipeline_sales_data_modeling
chmod -R 777 data/
```

2. Suba a infraestrutura via Docker:

```bash
docker compose up -d
```

3. Execute a DAG no Airflow:

- Acesse http://localhost:8080 no seu navegador.

- Usuário: admin | Senha: admin

- Ative a DAG ecommerce_daily_pipeline (clique no botão switch para deixá-lo azul) e clique no botão de Play (Trigger DAG).

- Acompanhe a execução das 3 tarefas (generate_raw_data -> process_data_spark -> archive_data).

4. Consulte os Dados Processados (PostgreSQL):
Conectar sua ferramenta de banco de dados (ex: DBeaver, pgAdmin) para visualizar o resultado final:

- Host: localhost
- Porta: 5433 (Redirecionada para evitar conflitos locais)
- Banco de Dados: airflow
- Usuário: airflow
- Senha: airflow
- Tabela: sales_enriched

5. Executando os Testes de Qualidade:
Para rodar a suíte de testes unitários do PySpark localmente dentro do container:

```bash
docker exec -it pipeline_sales_data_modeling-airflow-webserver-1 python -m pytest /opt/airflow/tests/ -v
```