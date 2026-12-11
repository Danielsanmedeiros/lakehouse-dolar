# Databricks notebook source
# MAGIC %md
# MAGIC # 03_gold · da Silver para as respostas sobre o dólar
# MAGIC
# MAGIC **Lakehouse do Dólar · projeto final**
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Parâmetros** | `catalogo` |
# MAGIC | **Entra** | `<catalogo>.silver.cotacoes_dolar` · as duas séries |
# MAGIC | **Sai** | `gold.dolar_mensal` (1 linha por série e mês) · `gold.dolar_anual` (1 linha por série e ano) · `gold.spread_compra_venda_mensal` (1 linha por mês) |
# MAGIC | **Filtro** | `NOT dq_fora_da_faixa`: a regra 4 da Silver tira da conta os valores fora de 1 a 15 R$/US$ |
# MAGIC | **Regra** | `CREATE OR REPLACE`: a Gold é recalculada inteira a cada execução |
# MAGIC
# MAGIC **A pergunta de negócio:** *como o dólar se comportou frente ao real desde 2015? Em que anos e meses ele mais
# MAGIC subiu ou caiu, quando ficou mais volátil, e qual é a diferença entre a PTAX de compra e a de venda?*
# MAGIC
# MAGIC Por que recalcular inteira: a Gold é **pequena** (centenas de linhas) e **derivada**. Tudo dá para refazer a
# MAGIC partir da Silver, e o Delta guarda as versões anteriores mesmo assim.
# MAGIC
# MAGIC As duas séries ficam no grão (`serie`), como a `fonte` nas aulas: somar compra com venda não quer dizer nada.

# COMMAND ----------

dbutils.widgets.text("catalogo", "cambio")
CATALOGO = dbutils.widgets.get("catalogo")
SILVER   = f"{CATALOGO}.silver.cotacoes_dolar"
GOLD     = f"{CATALOGO}.gold"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {GOLD}")


def comentar_colunas(tabela, comentarios):
    for coluna, texto in comentarios.items():
        spark.sql(f"ALTER TABLE {tabela} ALTER COLUMN {coluna} COMMENT '{texto}'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · O dólar mês a mês
# MAGIC `min_by` e `max_by` pegam o valor do **primeiro** e do **último** dia útil do mês numa passada só, sem
# MAGIC `row_number`. A variação do mês compara o fechamento com o fechamento do mês anterior (`lag`), que é como o
# MAGIC mercado fala: "o dólar subiu 3% em março".
# MAGIC
# MAGIC `soma_valor_brl` não é uma métrica de negócio: existe para a conferência da seção 4 (a soma da Gold tem que bater
# MAGIC com a soma da Silver).

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {GOLD}.dolar_mensal
COMMENT 'Dólar PTAX por mês e por série (compra e venda): abertura, fechamento, mínima, máxima, média e variação. Não some as séries. Origem: {SILVER}, sem as linhas marcadas como fora da faixa'
AS
WITH mensal AS (
  SELECT serie,
         CAST(date_trunc('MONTH', data_cotacao) AS DATE) AS mes,
         count(*)                                        AS dias_cotados,
         min_by(valor_brl, data_cotacao)                 AS abertura,
         max_by(valor_brl, data_cotacao)                 AS fechamento,
         min(valor_brl)                                  AS minimo,
         max(valor_brl)                                  AS maximo,
         CAST(avg(valor_brl) AS DECIMAL(10,4))           AS media,
         count_if(dq_salto_diario)                       AS dias_com_salto,
         sum(valor_brl)                                  AS soma_valor_brl
  FROM {SILVER}
  WHERE NOT dq_fora_da_faixa
  GROUP BY ALL
)
SELECT serie, mes, dias_cotados, abertura, fechamento, minimo, maximo, media,
       round((fechamento / lag(fechamento) OVER (PARTITION BY serie ORDER BY mes) - 1) * 100, 2) AS variacao_mes_pct,
       round((maximo / minimo - 1) * 100, 2)                                                    AS amplitude_pct,
       dias_com_salto,
       soma_valor_brl
FROM mensal
ORDER BY serie, mes
""")

comentar_colunas(f"{GOLD}.dolar_mensal", {
    "mes":              "Primeiro dia do mês",
    "dias_cotados":     "Dias úteis com cotação no mês",
    "abertura":         "R$/US$ no primeiro dia útil do mês",
    "fechamento":       "R$/US$ no último dia útil do mês",
    "variacao_mes_pct": "Fechamento contra o fechamento do mês anterior, em %. Nulo no primeiro mês do escopo",
    "amplitude_pct":    "Máxima sobre a mínima do mês, em %: quanto o dólar oscilou dentro do mês",
    "dias_com_salto":   "Dias com variação diária acima de 5% (regra 5 da Silver)",
    "soma_valor_brl":   "Soma das cotações do mês. Só para conferir a Gold contra a Silver",
})

display(spark.sql(f"SELECT * FROM {GOLD}.dolar_mensal WHERE serie = 'dolar_venda' ORDER BY mes DESC LIMIT 24"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · O dólar ano a ano
# MAGIC - `variacao_no_ano_pct`: fechamento do ano contra o fechamento do ano anterior. Em 2015, primeiro ano do escopo,
# MAGIC   não existe ano anterior na Silver, e a conta usa a abertura (02/01/2015). A coluna `base_da_variacao` diz qual
# MAGIC   das duas foi usada, para ninguém comparar sem saber.
# MAGIC - `volatilidade_diaria_pct`: desvio padrão da variação diária no ano. É a medida de "quanto o dólar chacoalhou".
# MAGIC - O ano corrente está **incompleto**: `dias_cotados` mostra quantos dias entraram.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {GOLD}.dolar_anual
COMMENT 'Dólar PTAX por ano e por série: variação no ano, mínima e máxima com as datas, volatilidade e maiores movimentos de um dia. O ano corrente está incompleto. Origem: {SILVER}, sem as linhas marcadas como fora da faixa'
AS
WITH anual AS (
  SELECT serie,
         year(data_cotacao)                                 AS ano,
         count(*)                                           AS dias_cotados,
         min_by(valor_brl, data_cotacao)                    AS abertura,
         max_by(valor_brl, data_cotacao)                    AS fechamento,
         min(valor_brl)                                     AS minimo,
         min_by(data_cotacao, valor_brl)                    AS data_do_minimo,
         max(valor_brl)                                     AS maximo,
         max_by(data_cotacao, valor_brl)                    AS data_do_maximo,
         CAST(avg(valor_brl) AS DECIMAL(10,4))              AS media,
         round(stddev(variacao_diaria_pct), 3)              AS volatilidade_diaria_pct,
         max(variacao_diaria_pct)                           AS maior_alta_diaria_pct,
         min(variacao_diaria_pct)                           AS maior_queda_diaria_pct,
         count_if(dq_salto_diario)                          AS dias_com_salto,
         sum(valor_brl)                                     AS soma_valor_brl
  FROM {SILVER}
  WHERE NOT dq_fora_da_faixa
  GROUP BY ALL
),
com_anterior AS (
  SELECT *, lag(fechamento) OVER (PARTITION BY serie ORDER BY ano) AS fechamento_ano_anterior
  FROM anual
)
SELECT serie, ano, dias_cotados, abertura, fechamento,
       round((fechamento / coalesce(fechamento_ano_anterior, abertura) - 1) * 100, 2) AS variacao_no_ano_pct,
       CASE WHEN fechamento_ano_anterior IS NULL THEN 'abertura do ano'
            ELSE 'fechamento do ano anterior' END                                    AS base_da_variacao,
       minimo, data_do_minimo, maximo, data_do_maximo, media,
       volatilidade_diaria_pct, maior_alta_diaria_pct, maior_queda_diaria_pct,
       dias_com_salto, soma_valor_brl
FROM com_anterior
ORDER BY serie, ano
""")

comentar_colunas(f"{GOLD}.dolar_anual", {
    "variacao_no_ano_pct":     "Fechamento do ano contra a base de base_da_variacao, em %",
    "base_da_variacao":        "fechamento do ano anterior; ou abertura do ano, no primeiro ano do escopo",
    "volatilidade_diaria_pct": "Desvio padrão da variação diária no ano, em pontos percentuais",
    "maior_alta_diaria_pct":   "Maior alta de um dia no ano, em %",
    "maior_queda_diaria_pct":  "Maior queda de um dia no ano, em % (negativa)",
    "soma_valor_brl":          "Soma das cotações do ano. Só para conferir a Gold contra a Silver",
})

display(spark.sql(f"SELECT * FROM {GOLD}.dolar_anual WHERE serie = 'dolar_venda' ORDER BY ano"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Compra contra venda, mês a mês
# MAGIC A PTAX de venda é a que corrige contratos; a de compra é a que o mercado paga. Esta tabela junta as duas séries
# MAGIC **pela data** (só os dias em que as duas existem) e mede a diferença. Ela também é a sexta regra de qualidade,
# MAGIC que só dá para checar com as duas séries juntas: **a compra nunca pode ser maior que a venda**.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {GOLD}.spread_compra_venda_mensal
COMMENT 'Diferença entre a PTAX de venda e a de compra, por mês, nos dias em que as duas séries existem. Origem: {SILVER}, sem as linhas marcadas como fora da faixa'
AS
WITH venda  AS (SELECT data_cotacao, valor_brl FROM {SILVER} WHERE serie = 'dolar_venda'  AND NOT dq_fora_da_faixa),
     compra AS (SELECT data_cotacao, valor_brl FROM {SILVER} WHERE serie = 'dolar_compra' AND NOT dq_fora_da_faixa)
SELECT CAST(date_trunc('MONTH', v.data_cotacao) AS DATE)           AS mes,
       count(*)                                                    AS dias_com_as_duas,
       CAST(avg(v.valor_brl - c.valor_brl) AS DECIMAL(10,5))       AS spread_medio_brl,
       max(v.valor_brl - c.valor_brl)                              AS spread_maximo_brl,
       round(avg((v.valor_brl - c.valor_brl) / v.valor_brl) * 100, 4) AS spread_medio_pct,
       count_if(c.valor_brl > v.valor_brl)                         AS dias_compra_acima_da_venda
FROM venda v
JOIN compra c ON c.data_cotacao = v.data_cotacao
GROUP BY ALL
ORDER BY mes
""")

comentar_colunas(f"{GOLD}.spread_compra_venda_mensal", {
    "dias_com_as_duas":           "Dias úteis do mês com cotação de compra e de venda",
    "spread_medio_brl":           "Média de venda menos compra, em reais por dólar",
    "spread_medio_pct":           "Média de (venda - compra) / venda, em %",
    "dias_compra_acima_da_venda": "Regra de qualidade: tem que ser zero",
})

display(spark.sql(f"SELECT * FROM {GOLD}.spread_compra_venda_mensal ORDER BY mes DESC LIMIT 24"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Conferências
# MAGIC A Gold tem que somar, por série, **o mesmo que a Silver filtrada**: mesmo número de dias e mesma soma de
# MAGIC cotações, nas duas tabelas por série. `DECIMAL` não tem erro de arredondamento: a soma bate no último dígito.
# MAGIC O spread tem que ter um dia para cada data em que as duas séries existem, e nenhum dia com compra acima da venda.

# COMMAND ----------

conf = spark.sql(f"""
WITH s AS (SELECT serie, count(*) AS dias, sum(valor_brl) AS soma
           FROM {SILVER} WHERE NOT dq_fora_da_faixa GROUP BY serie),
     m AS (SELECT serie, sum(dias_cotados) AS dias, sum(soma_valor_brl) AS soma FROM {GOLD}.dolar_mensal GROUP BY serie),
     a AS (SELECT serie, sum(dias_cotados) AS dias, sum(soma_valor_brl) AS soma FROM {GOLD}.dolar_anual  GROUP BY serie)
SELECT s.serie,
       s.dias  AS dias_na_silver,  m.dias AS dias_na_mensal,  a.dias AS dias_na_anual,
       s.soma  AS soma_na_silver,  m.soma AS soma_na_mensal,  a.soma AS soma_na_anual,
       s.dias = m.dias AND s.dias = a.dias AND s.soma = m.soma AND s.soma = a.soma AS bate
FROM s JOIN m USING (serie) JOIN a USING (serie)
ORDER BY s.serie
""")
display(conf)

# COMMAND ----------

conf_spread = spark.sql(f"""
SELECT (SELECT count(*)
        FROM {SILVER} v JOIN {SILVER} c ON c.data_cotacao = v.data_cotacao
        WHERE v.serie = 'dolar_venda' AND c.serie = 'dolar_compra'
          AND NOT v.dq_fora_da_faixa AND NOT c.dq_fora_da_faixa)            AS datas_com_as_duas_na_silver,
       sum(dias_com_as_duas)                                                AS dias_no_spread,
       sum(dias_compra_acima_da_venda)                                      AS dias_compra_acima_da_venda
FROM {GOLD}.spread_compra_venda_mensal
""")
display(conf_spread)

# COMMAND ----------

ruins = conf.where("NOT bate").count()
cs = conf_spread.first()
if conf.count() != 2 or ruins:
    raise ValueError("a Gold por série não bate com a Silver")
if cs.datas_com_as_duas_na_silver != cs.dias_no_spread:
    raise ValueError(f"spread: {cs.dias_no_spread} dias na Gold, {cs.datas_com_as_duas_na_silver} na Silver")
if cs.dias_compra_acima_da_venda:
    raise ValueError(f"regra 6 violada: {cs.dias_compra_acima_da_venda} dias com compra acima da venda")
print("Gold bate com a Silver: dias e somas por série, e o spread dia a dia. Compra nunca acima da venda.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · As respostas
# MAGIC Consultas de leitura em cima da Gold, sempre com a PTAX de **venda** (a de referência para contratos).

# COMMAND ----------

# MAGIC %md
# MAGIC **Em que anos o dólar mais subiu e mais caiu, e quando ficou mais volátil?**

# COMMAND ----------

display(spark.sql(f"""
SELECT ano, dias_cotados, abertura, fechamento, variacao_no_ano_pct, base_da_variacao,
       maximo, data_do_maximo, volatilidade_diaria_pct, dias_com_salto
FROM {GOLD}.dolar_anual
WHERE serie = 'dolar_venda'
ORDER BY variacao_no_ano_pct DESC
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC **Os 10 meses de maior alta e os 10 de maior queda**

# COMMAND ----------

display(spark.sql(f"""
WITH ranking AS (
  SELECT mes, fechamento, variacao_mes_pct, amplitude_pct,
         row_number() OVER (ORDER BY variacao_mes_pct DESC) AS pos_alta,
         row_number() OVER (ORDER BY variacao_mes_pct ASC)  AS pos_queda
  FROM {GOLD}.dolar_mensal
  WHERE serie = 'dolar_venda' AND variacao_mes_pct IS NOT NULL
)
SELECT CASE WHEN pos_alta <= 10 THEN 'maior alta' ELSE 'maior queda' END AS lado,
       mes, fechamento, variacao_mes_pct, amplitude_pct
FROM ranking
WHERE pos_alta <= 10 OR pos_queda <= 10
ORDER BY variacao_mes_pct DESC
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC **Qual é a diferença entre compra e venda, e ela mudou com o tempo?**

# COMMAND ----------

display(spark.sql(f"""
SELECT year(mes) AS ano, sum(dias_com_as_duas) AS dias,
       CAST(avg(spread_medio_brl) AS DECIMAL(10,5)) AS spread_medio_brl,
       round(avg(spread_medio_pct), 4)              AS spread_medio_pct
FROM {GOLD}.spread_compra_venda_mensal
GROUP BY ALL
ORDER BY ano
"""))

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {GOLD}.dolar_anual").select("version", "timestamp", "operation"))
