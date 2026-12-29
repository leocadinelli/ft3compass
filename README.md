# FT3Compass — Engenharia de Dados | Market Intelligence

**Pipeline de Engenharia de Dados utilizando Databricks, PySpark, Delta Lake e arquitetura Medallion para integração e análise de dados do mercado financeiro e de commodities.**

[![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)](https://www.python.org/)
[![Databricks](https://img.shields.io/badge/Databricks-EA3E2B?style=for-the-badge&logo=databricks&logoColor=white)](https://www.databricks.com/)
[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Delta Lake](https://img.shields.io/badge/Delta%20Lake-003366?style=for-the-badge)](https://delta.io/)

---

## 1. Sobre o projeto

O **FT3Compass** é um projeto de Engenharia de Dados desenvolvido no Databricks, com o objetivo de construir um pipeline de integração, processamento e consolidação de dados históricos do mercado financeiro e de commodities.

O projeto utiliza dados históricos da Petrobras (PETR4), provenientes da B3 por meio da API brapi, e preços internacionais do petróleo Brent, disponibilizados pela U.S. Energy Information Administration (EIA).

A solução implementa uma arquitetura Medallion, organizando o fluxo de dados em quatro camadas:

**LANDING → BRONZE → SILVER → GOLD**

O objetivo é demonstrar a aplicação prática de conceitos de Engenharia de Dados, incluindo ingestão via API REST, processamento distribuído, armazenamento em Delta Lake, tratamento de dados, atualização incremental e construção de estruturas analíticas.

## 2. Objetivos

- Desenvolver pipelines de ingestão de dados utilizando Python e APIs REST.
- Implementar uma arquitetura Medallion no Databricks.
- Armazenar dados em formato JSON e Delta Lake.
- Processar e transformar dados utilizando PySpark.
- Implementar estratégias de atualização incremental com Delta MERGE.
- Aplicar verificações de qualidade e duplicidade.
- Consolidar dados de diferentes fontes para análises históricas.
- Disponibilizar indicadores analíticos para consumo em dashboards.

## 3. Fontes de dados

O projeto utiliza duas fontes externas:

### B3 — Histórico de ações PETR4

**Provedor:** [brapi.dev](https://brapi.dev/)

| Característica | Configuração |
|---|---|
| Ativo | PETR4 – Petrobras |
| Endpoint | `/api/v2/stocks/historical` |
| Periodicidade | Diária |
| Histórico | Últimos 10 anos |
| Formato de origem | JSON |
| Autenticação | Bearer Token |

São extraídos os registros históricos de cotação da Petrobras, incluindo data e preço de fechamento.

### EIA — Petróleo Brent

**Instituição:** [U.S. Energy Information Administration](https://www.eia.gov/)

| Característica | Configuração |
|---|---|
| Indicador | Europe Brent Spot Price FOB |
| Identificador | RBRTE |
| Periodicidade | Mensal |
| Unidade | US$/barril |
| Histórico | Desde janeiro de 2000 |
| Formato de origem | JSON |

A série histórica permite acompanhar a evolução dos preços internacionais do petróleo Brent.

## 4. Arquitetura da solução

A solução utiliza a arquitetura Medallion para organizar o ciclo de vida dos dados.

### LANDING — Ingestão

Responsável pela captura e armazenamento dos dados originais das APIs.

- Requisições HTTP utilizando Python e Requests.
- Autenticação por API Key.
- Armazenamento dos arquivos em formato JSON.
- Utilização de Unity Catalog Volumes.
- Preservação da estrutura original das respostas.

**Localização:**

`/Volumes/ft3compass/landing/arquivos_json`

### BRONZE — Estruturação

Responsável pela leitura e normalização estrutural dos arquivos JSON.

Principais atividades:

- Leitura dos arquivos utilizando Spark.
- Explosão de estruturas aninhadas com `explode`.
- Seleção e renomeação de campos.
- Conversão dos dados para estruturas tabulares.
- Persistência em Delta Lake.
- Particionamento dos dados da EIA por ano.

### SILVER — Tratamento e qualidade

Responsável pela padronização e disponibilização dos dados tratados.

Principais atividades:

- Conversão e padronização de datas.
- Conversão de campos numéricos.
- Validação de duplicidades.
- Padronização de estruturas.
- Atualização incremental utilizando Delta MERGE para os dados da B3.
- Substituição integral da série histórica da EIA utilizando OVERWRITE.

**Tabelas de referência:**

- `ft3compass.silver.dados_b3_diario`
- `ft3compass.silver.dados_eia_diario`

### GOLD — Consolidação analítica

Responsável pela integração das informações e disponibilização dos indicadores para análise.

Principais atividades:

- Consolidação mensal dos preços da PETR4.
- Consolidação mensal dos preços do Brent.
- Cruzamento das séries históricas.
- Cálculo de retornos percentuais mensais.
- Normalização dos indicadores utilizando base 100.
- Cálculo da correlação histórica entre os retornos.

**Principal objeto analítico:**

`ft3compass.gold.vw_petr4_brent_dashboard`

A estrutura permite comparar o comportamento histórico da ação PETR4 com a evolução internacional dos preços do petróleo Brent.

## 5. Estrutura do repositório

```text
ft3compass/
│
├── read.me
│
└── src/
    │
    ├── ingestion/
    │   ├── nb_b3_ingestion.ipynb
    │   └── nb_eia_ingestion.ipynb
    │
    ├── processing/
    │   ├── nb_json_to_delta_bronze.ipynb
    │   └── nb_silver_data_processing.ipynb
    │
    └── transformation/
        └── nb_gold_consolidacao.ipynb
```

## 6. Tecnologias utilizadas

| Tecnologia | Aplicação |
|---|---|
| Python | Desenvolvimento dos processos de ingestão |
| Requests | Consumo de APIs REST |
| JSON | Armazenamento dos dados de origem |
| Python-dotenv | Gerenciamento de credenciais |
| Databricks | Ambiente de desenvolvimento e processamento |
| Apache Spark | Processamento distribuído |
| PySpark | Transformação e tratamento dos dados |
| Spark SQL | Consultas e consolidação analítica |
| Delta Lake | Armazenamento e gerenciamento dos dados |
| Unity Catalog | Governança e organização dos dados |
| Git / GitHub | Versionamento e documentação |

## 7. Segurança e gerenciamento de credenciais

As credenciais das APIs são armazenadas externamente ao código-fonte, utilizando variáveis de ambiente.

Exemplo de arquivo `.env`:

```env
b3_api_key=SUA_CHAVE_BRAPI
eia_api_key=SUA_CHAVE_EIA
```

O arquivo `.env` não deve ser versionado no GitHub.

O projeto utiliza autenticação Bearer para a API brapi e chave de acesso para a API EIA.

## 8. Execução do pipeline

A execução está organizada em três etapas principais:

**1. Ingestão**

Executar os notebooks:

- `nb_b3_ingestion.ipynb`
- `nb_eia_ingestion.ipynb`

**2. Processamento**

Executar os notebooks:

- `nb_json_to_delta_bronze.ipynb`
- `nb_silver_data_processing.ipynb`

**3. Transformação**

Executar:

- `nb_gold_consolidacao.ipynb`

A execução deve respeitar a dependência entre as camadas, garantindo que os dados estejam disponíveis antes do processamento subsequente.

## 9. Resultados e aplicações analíticas

A camada Gold permite explorar a relação histórica entre a cotação da Petrobras e os preços internacionais do petróleo.

Entre as possibilidades de análise estão:

- Evolução histórica da PETR4.
- Evolução histórica do petróleo Brent.
- Comparação dos retornos percentuais mensais.
- Comparação das séries normalizadas em base 100.
- Correlação histórica entre os retornos dos ativos.
- Identificação de períodos de movimentos semelhantes ou divergentes.

Esses indicadores podem apoiar análises exploratórias de mercado e servir como base para dashboards analíticos.

## 10. Roadmap de evolução

O projeto está em desenvolvimento contínuo. Entre as próximas evoluções planejadas estão:

- [ ] Automatização da execução dos pipelines.
- [ ] Implementação de mecanismos de retry e tratamento de falhas nas APIs.
- [ ] Aprimoramento da estratégia incremental na camada Bronze.
- [ ] Evolução das regras de qualidade e monitoramento dos dados.
- [ ] Inclusão de novas fontes de dados econômicos.
- [ ] Ampliação dos indicadores analíticos na camada Gold.
- [ ] Otimização das tabelas Delta.
- [ ] Desenvolvimento de dashboards para acompanhamento dos indicadores.

## 11. Considerações finais

O FT3Compass representa uma implementação prática de conceitos de Engenharia de Dados utilizando tecnologias do ecossistema Databricks.

O projeto demonstra o desenvolvimento de um fluxo completo de dados, desde a ingestão de fontes externas até a disponibilização de informações estruturadas para análise.

A arquitetura foi construída com foco em organização, escalabilidade, qualidade e evolução contínua dos processos de dados.

---

**Projeto:** FT3Compass  
**Domínio:** Data Engineering | Market Intelligence  
**Arquitetura:** Medallion Architecture  
**Plataforma:** Databricks  
**Linguagens:** Python | SQL  
**Processamento:** Apache Spark / PySpark  
**Armazenamento:** Delta Lake  
**Fontes:** B3 (brapi) | EIA

**Desenvolvido por Leonardo Cadinelli.**

[GitHub — FT3Compass](https://github.com/leocadinelli/ft3compass)
