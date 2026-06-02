"""
Bronze · Pedidos — EmpregaDados
================================
Ingestão crua dos CSVs de pedidos do EmpregaDados (food delivery) na camada
bronze do Delta Lake. Sem transformações além de adicionar metadados de origem.

Executar no Databricks (cluster compatível com Spark 3.4+).
"""
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    DoubleType, TimestampType,
)

spark = SparkSession.builder.appName("Bronze_Pedidos").getOrCreate()

# ------------------------------------------------------------
# Schema explícito (não confiar em inferência)
# ------------------------------------------------------------
schema_pedidos = StructType([
    StructField("id_pedido",            IntegerType(),   nullable=False),
    StructField("id_estabelecimento",   IntegerType(),   nullable=False),
    StructField("data_pedido",          TimestampType(), nullable=False),
    StructField("valor_total",          DoubleType(),    nullable=False),
    StructField("forma_pagamento",      StringType(),    nullable=True),
    StructField("status_pedido",        StringType(),    nullable=False),
])

INPUT_PATH  = "/Volumes/main/empregadados/raw/pedidos/*.csv"
BRONZE_PATH = "/Volumes/main/empregadados/bronze/pedidos"

# ------------------------------------------------------------
# Leitura + metadados de origem
# ------------------------------------------------------------
df_bronze = (
    spark.read
         .schema(schema_pedidos)
         .option("header", True)
         .option("delimiter", ",")
         .csv(INPUT_PATH)
         .withColumn("_arquivo_origem",  F.input_file_name())
         .withColumn("_ingestao_ts",     F.current_timestamp())
)

# ------------------------------------------------------------
# Escrita Delta — modo overwrite na carga inicial, append daí pra frente
# ------------------------------------------------------------
(df_bronze
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(BRONZE_PATH))

print(f"Bronze pedidos OK. Linhas: {df_bronze.count():,}")
