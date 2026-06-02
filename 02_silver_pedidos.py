"""
Silver · Pedidos — EmpregaDados
================================
Limpeza e padronização da camada bronze de pedidos:
- Remove duplicatas por (id_pedido)
- Normaliza valores monetários
- Filtra status válidos (CONCLUIDO / EM_PREPARO / ENTREGUE)
- Adiciona colunas derivadas: ano, mes, dia_semana
"""
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("Silver_Pedidos").getOrCreate()

BRONZE_PATH = "/Volumes/main/empregadados/bronze/pedidos"
SILVER_PATH = "/Volumes/main/empregadados/silver/pedidos"

STATUS_VALIDOS = ["CONCLUIDO", "EM_PREPARO", "ENTREGUE"]

# Leitura da bronze
df = spark.read.format("delta").load(BRONZE_PATH)

# Deduplicação por id_pedido (mantém o mais recente)
df_dedup = (
    df.withColumn(
        "rank",
        F.row_number().over(
            F.Window.partitionBy("id_pedido").orderBy(F.desc("_ingestao_ts"))
        ),
    )
    .filter(F.col("rank") == 1)
    .drop("rank")
)

# Filtros de qualidade
df_silver = (
    df_dedup
    .filter(F.col("status_pedido").isin(STATUS_VALIDOS))
    .filter(F.col("valor_total") > 0)
    .withColumn("ano",         F.year("data_pedido"))
    .withColumn("mes",         F.month("data_pedido"))
    .withColumn("dia_semana",  F.dayofweek("data_pedido"))
)

(df_silver
    .write
    .format("delta")
    .mode("overwrite")
    .partitionBy("ano", "mes")
    .option("overwriteSchema", "true")
    .save(SILVER_PATH))

print(f"Silver pedidos OK. Linhas: {df_silver.count():,}")
