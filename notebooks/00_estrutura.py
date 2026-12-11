# Databricks notebook source
# MAGIC %md
# MAGIC # 00_estrutura · o catálogo do lakehouse do dólar
# MAGIC
# MAGIC **Lakehouse do Dólar · projeto final**
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Parâmetros** | `catalogo` (default `cambio`; use `workspace` se o seu usuário não puder criar catálogo) |
# MAGIC | **Cria** | o catálogo, os schemas `bronze`, `silver` e `gold`, e os volumes `bronze.landing` e `bronze.checkpoints` |
# MAGIC | **Regra** | tudo com `IF NOT EXISTS`: rodar de novo não muda nada |
# MAGIC
# MAGIC É a primeira task do Job. Os outros notebooks também garantem o que precisam, mas a estrutura inteira nasce aqui,
# MAGIC num lugar só.

# COMMAND ----------

dbutils.widgets.text("catalogo", "cambio")
CATALOGO = dbutils.widgets.get("catalogo")

comandos = [
    f"CREATE CATALOG IF NOT EXISTS {CATALOGO}",
    f"CREATE SCHEMA  IF NOT EXISTS {CATALOGO}.bronze COMMENT 'Como a API do Banco Central mandou: texto, sem tratamento'",
    f"CREATE SCHEMA  IF NOT EXISTS {CATALOGO}.silver COMMENT 'Cotações tipadas, uma por série e por dia, com as regras de qualidade aplicadas'",
    f"CREATE SCHEMA  IF NOT EXISTS {CATALOGO}.gold   COMMENT 'Respostas: o dólar por mês, por ano e o spread entre compra e venda'",
    f"CREATE VOLUME  IF NOT EXISTS {CATALOGO}.bronze.landing     COMMENT 'Respostas da API SGS, byte a byte'",
    f"CREATE VOLUME  IF NOT EXISTS {CATALOGO}.bronze.checkpoints COMMENT 'Memória do Auto Loader: um checkpoint por série'",
]
for c in comandos:
    print(c)
    spark.sql(c)

# COMMAND ----------

display(spark.sql(f"SHOW SCHEMAS IN {CATALOGO}"))

# COMMAND ----------

display(spark.sql(f"SHOW VOLUMES IN {CATALOGO}.bronze"))
