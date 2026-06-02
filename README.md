# EmpregaDados — Pipeline Medallion (Databricks + Delta Lake)

Pipeline de dados em **arquitetura medallion** (Bronze → Silver → Gold) implementado no **Databricks** com **PySpark** e **Delta Lake**, transformando dados crus de pedidos e estabelecimentos de delivery em tabelas analíticas prontas para consumo no Power BI.

---

## Arquitetura

![Arquitetura Medallion](arquitetura.png)

| Camada | Conteúdo | Transformação |
|---|---|---|
| **Bronze** | Pedidos e estabelecimentos **crus** | Apenas ingestão + metadados (`_arquivo_origem`, `_ingestao_ts`) |
| **Silver** | Dados **limpos** e padronizados | Deduplicação por chave, filtro de status válido, normalização de valores, colunas derivadas (ano/mês/dia_semana) |
| **Gold** | Tabelas **agregadas** para BI/ML | Faturamento por estabelecimento, ticket médio, qtd pedidos por mês |

---

## Por que medallion?

- **Bronze é o "armazém de backup"** — se a lógica de Silver der ruim, eu volto na Bronze e reprocesso.
- **Silver é a fonte de verdade** — todas as análises começam aqui.
- **Gold é o atalho** — dados pré-agregados pro dashboard rodar rápido.

Sem essa separação, qualquer mudança quebra tudo. Com ela, cada camada é independente e versionável (Delta Lake faz time travel).

---

## Stack

| Camada | Tecnologia |
|--------|-----------|
| Plataforma | Databricks Community / Free Edition |
| Engine | Apache Spark 3.4+ |
| Storage | Delta Lake |
| Linguagem | PySpark (Python) |
| Consumo | Power BI conectado via Databricks ODBC |

---

## Como rodar

1. Clonar este repo
2. Importar os `.py` como notebooks no Databricks
3. Criar volumes no Unity Catalog: `main.empregadados.raw|bronze|silver|gold`
4. Colocar os CSVs de pedidos em `/Volumes/main/empregadados/raw/pedidos/`
5. Rodar os notebooks na ordem:

```
01_bronze_pedidos.py    # Ingestão crua
02_silver_pedidos.py    # Limpeza + dedup + partições
03_gold_vendas.py       # Agregações para BI
```

---

## Estrutura do repo

```
.
├── 01_bronze_pedidos.py     # Ingestão crua (Delta, sem transformação)
├── 02_silver_pedidos.py     # Limpeza, dedup, partições por ano/mês
├── 03_gold_vendas.py        # Agregações por estabelecimento × mês
├── arquitetura.png          # Diagrama do pipeline
└── README.md                # este arquivo
```

---

## Decisões de arquitetura

- **Schema explícito na Bronze:** evita inferência do Spark (que erra em valores brasileiros tipo "R$ 1.234,56").
- **Window function pra dedup:** `row_number().over(partitionBy(id_pedido).orderBy(_ingestao_ts desc))` — mantém o registro mais recente.
- **Partição por ano/mês na Silver:** acelera queries de "vendas em maio/2024" em ~10×.
- **Delta Lake (não Parquet puro):** ganho de ACID + time travel + auto-otimização (`OPTIMIZE`/`Z-ORDER`).

---

## O que esse projeto demonstra

- Domínio da **arquitetura medallion** (padrão Databricks/Lakehouse)
- **PySpark idiomático** (Window, agg, partition)
- **Delta Lake** (não só Parquet)
- **Schema enforcement** + metadados de ingestão
- Pipeline reprodutível, versionável e escalonável

---

## Autor

**Jair Pereira da Silva Júnior** — Analista de Dados
GitHub: [@Jair-pc](https://github.com/Jair-pc) · [Portfólio](https://github.com/Jair-pc/portfolio_site)
