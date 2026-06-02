"""
Gold · Vendas Total por Pedido — EmpregaDados
==============================================
Camada de consumo: cria a tabela agregada de vendas totais por
estabelecimento e por período (mês), pronta para dashboards e ML.
"""
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("Gold_Vendas").getOrCreate()

SILVER_PATH = "/Volumes/main/empregadados/silver/pedidos"
GOLD_VENDAS = "/Volumes/main/empregadados/gold/vendas_total_pedidos"
GOLD_TOTAL  = "/Volumes/main/empregadados/gold/total_estabelecimento"

silver = spark.read.format("delta").load(SILVER_PATH)

# ------------------------------------------------------------
# 1. Vendas total por pedido (granularidade = pedido)
# ------------------------------------------------------------
gold_vendas = (
    silver.groupBy("id_estabelecimento", "ano", "mes", "id_pedido")
          .agg(
              F.sum("valor_total").alias("valor_pedido"),
              F.count("*").alias("itens_pedido"),
              F.first("forma_pagamento").alias("forma_pagamento"),
          )
)

gold_vendas.write.format("delta").mode("overwrite").save(GOLD_VENDAS)

# ------------------------------------------------------------
# 2. Total por estabelecimento por mês (granularidade = mês)
# ------------------------------------------------------------
gold_total = (
    gold_vendas.groupBy("id_estabelecimento", "ano", "mes")
               .agg(
                   F.sum("valor_pedido").alias("faturamento_mes"),
                   F.count("id_pedido").alias("qtd_pedidos"),
                   F.avg("valor_pedido").alias("ticket_medio"),
               )
)

gold_total.write.format("delta").mode("overwrite").save(GOLD_TOTAL)

print("Gold vendas OK. Pronto para Power BI.")
