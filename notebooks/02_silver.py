# Databricks notebook source
# MAGIC %md
# MAGIC # 02_silver · da Bronze para a Silver: uma cotação por série e por dia
# MAGIC
# MAGIC **Lakehouse do Dólar · projeto final**
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Parâmetros** | `serie` (`1` venda ou `10813` compra) · `catalogo` |
# MAGIC | **Entra** | `<catalogo>.bronze.<série>_raw` · 1 linha = 1 cotação **de uma extração**, em texto |
# MAGIC | **Sai** | `<catalogo>.silver.cotacoes_dolar` · 1 linha = 1 dia útil de uma série, na versão mais nova |
# MAGIC | **Chave** | `(serie_codigo, data_cotacao)` |
# MAGIC | **Versão** | `extraido_em`, o dia da extração (a API não tem campo de revisão) |
# MAGIC | **Regra** | rodar de novo não insere nem atualiza nada: o 2º `MERGE` mexe em **zero linhas**, e o notebook prova isso |
# MAGIC
# MAGIC As promessas da Silver:
# MAGIC 1. **Grão.** Uma linha por série e por dia útil. Na Bronze, o mesmo dia aparece uma vez **por extração**.
# MAGIC 2. **Tipo.** `data` em texto `dd/MM/aaaa` vira `DATE`; `valor` em texto vira `DECIMAL(10,4)`, sem erro de ponto flutuante.
# MAGIC 3. **Escopo.** Tudo o que a API mandou desde `ano_inicio` fica; as regras de qualidade dizem, por escrito, o que sai e o que é marcado.
# MAGIC 4. **Versão.** `MERGE` por `(serie_codigo, data_cotacao)`: dia novo entra, valor revisado numa extração mais nova atualiza, o resto não é tocado.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

SERIES = {
    "1":     "dolar_venda",
    "10813": "dolar_compra",
}

dbutils.widgets.dropdown("serie", "1", list(SERIES))
dbutils.widgets.text("catalogo", "cambio")

CODIGO   = dbutils.widgets.get("serie")
CATALOGO = dbutils.widgets.get("catalogo")
NOME     = SERIES[CODIGO]
BRONZE   = f"{CATALOGO}.bronze.{NOME}_raw"
SILVER   = f"{CATALOGO}.silver.cotacoes_dolar"

print(f"serie={CODIGO} ({NOME})  {BRONZE} -> {SILVER}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0 · O contrato
# MAGIC Schema **explícito**, com `COMMENT` em cada coluna. A `PRIMARY KEY` é informativa no Unity Catalog: documenta a
# MAGIC chave, mas quem impede duplicata é o `MERGE`. O Change Data Feed fica ligado para guardar o antes e o depois de
# MAGIC cada revisão que o Banco Central fizer.

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.silver")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SILVER} (
  serie_codigo          INT           NOT NULL COMMENT 'Código da série no SGS do Banco Central: 1 = PTAX venda, 10813 = PTAX compra',
  serie                 STRING        NOT NULL COMMENT 'Nome da série: dolar_venda ou dolar_compra',
  data_cotacao          DATE          NOT NULL COMMENT 'Dia útil da cotação. A API só publica dias úteis',
  valor_brl             DECIMAL(10,4)          COMMENT 'Reais por 1 dólar americano (PTAX), 4 casas como na API',
  variacao_diaria_pct   DECIMAL(8,4)           COMMENT 'Variação em % sobre o dia útil anterior da mesma série. Nula no primeiro dia do escopo',
  dq_fora_da_faixa      BOOLEAN       NOT NULL COMMENT 'Regra de qualidade: valor fora de 1 a 15 R$/US$. Marcada fica na Silver, mas a Gold não usa',
  dq_salto_diario       BOOLEAN       NOT NULL COMMENT 'Regra de qualidade: variação diária acima de 5% (para mais ou para menos). Evento real, fica em todas as camadas',
  extraido_em           DATE                   COMMENT 'Versão: dia da extração em que este valor foi visto pela primeira vez. Decide o MERGE',
  _arquivo_origem       STRING                 COMMENT 'Arquivo da landing de onde a versão atual veio',
  _atualizado_na_silver TIMESTAMP              COMMENT 'Quando o MERGE gravou esta versão',
  CONSTRAINT cotacoes_dolar_pk PRIMARY KEY (serie_codigo, data_cotacao)
)
COMMENT 'Cotação diária do dólar (PTAX, Banco Central), uma linha por série e por dia útil, desde 2015, na versão mais nova'
TBLPROPERTIES (delta.enableChangeDataFeed = true)
""")
COLUNAS = spark.table(SILVER).columns          # o contrato, lido da própria tabela

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Tipo: do texto da API para o contrato
# MAGIC
# MAGIC | Coluna da Silver | Bronze | Decisão |
# MAGIC |---|---|---|
# MAGIC | `data_cotacao` | `data`, texto `02/01/2015` | `try_to_timestamp(data, 'dd/MM/yyyy')`. Formato **explícito**: sem ele, `02/01` poderia virar 1º de fevereiro. Texto inválido vira nulo, e a regra 1 pega |
# MAGIC | `valor_brl` | `valor`, texto `"2.6929"` | `try_cast` para `DECIMAL(10,4)`: a API manda 4 casas, e `DOUBLE` traria lixo de ponto flutuante nas somas da Gold |
# MAGIC | `extraido_em` | `_source_file` | tirada do nome do arquivo: `.../extraido_em=2026-12-11.json` |
# MAGIC | `serie_codigo`, `serie` | parâmetro | a Bronze é uma tabela por série, a Silver junta as duas |

# COMMAND ----------

bronze = spark.table(BRONZE)

tipado = bronze.select(
    F.lit(int(CODIGO)).alias("serie_codigo"),
    F.lit(NOME).alias("serie"),
    F.expr("CAST(try_to_timestamp(data, 'dd/MM/yyyy') AS DATE)").alias("data_cotacao"),
    F.expr("try_cast(valor AS DECIMAL(10,4))").alias("valor_brl"),
    F.expr(r"CAST(try_to_timestamp(regexp_extract(_source_file, 'extraido_em=([0-9-]+)\\.json', 1), 'yyyy-MM-dd') AS DATE)").alias("extraido_em"),
    F.col("_source_file").alias("_arquivo_origem"),
)
print(f"Bronze: {bronze.count()} linhas (cotações de todas as extrações)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Olhar o dado antes de escrever regra
# MAGIC As regras da seção 3 saíram **deste perfil**, e não de palpite. Na extração de 11/12/2026, as duas séries
# MAGIC tinham o mesmo desenho:
# MAGIC
# MAGIC | | PTAX venda (1) | PTAX compra (10813) |
# MAGIC |---|---|---|
# MAGIC | cotações de 02/01/2015 a 11/12/2026 | 2.996 | 2.996 |
# MAGIC | menor valor | 2,5754 em 22/01/2015 | 2,5748 em 22/01/2015 |
# MAGIC | maior valor | 6,2086 em 02/01/2025 | 6,2080 em 02/01/2025 |
# MAGIC | sábado ou domingo | 0 | 0 |
# MAGIC | maior variação diária | +9,19% em 26/10/2026 | +9,19% em 26/10/2026 |
# MAGIC | variações acima de 5% | 3 dias | 3 dias |
# MAGIC | desvio padrão da variação diária | 0,93% | 0,93% |
# MAGIC
# MAGIC Duas descobertas que mudaram as regras:
# MAGIC - **Salto de 8,8% num dia não é erro.** Em 18/05/2017 (o dia seguinte à divulgação da delação da JBS) o dólar
# MAGIC   subiu 8,79%. Uma regra "variação acima de 5% é erro" jogaria fora o dia mais importante da série. Por isso o salto
# MAGIC   é **marcado**, e não removido: é o equivalente da profundidade negativa da aula 3.
# MAGIC - **O valor nunca saiu de 2,57 a 6,21.** Uma faixa de 1 a 15 deixa folga de mais de 100% para cima e de 60% para
# MAGIC   baixo: o que cair fora disso é erro de digitação ou de casa decimal (um `57407` no lugar de `5.7407`), e não câmbio.

# COMMAND ----------

perfil_janela = Window.partitionBy("_arquivo_origem").orderBy("data_cotacao")
display(tipado.agg(
    F.count("*").alias("linhas"),
    F.countDistinct("data_cotacao").alias("datas_distintas"),
    F.min("data_cotacao").alias("primeira_data"),
    F.max("data_cotacao").alias("ultima_data"),
    F.min("valor_brl").alias("menor_valor"),
    F.max("valor_brl").alias("maior_valor"),
    F.count_if(F.dayofweek("data_cotacao").isin(1, 7)).alias("sabado_ou_domingo"),
    F.count_if(F.col("valor_brl").isNull()).alias("valor_nulo_ou_invalido"),
))

# COMMAND ----------

display(tipado
        .withColumn("variacao_pct", F.round((F.col("valor_brl") / F.lag("valor_brl").over(perfil_janela) - 1) * 100, 2))
        .where(F.abs("variacao_pct") > 3)
        .select("data_cotacao", "valor_brl", "variacao_pct")
        .dropDuplicates(["data_cotacao"])
        .orderBy(F.desc(F.abs("variacao_pct"))))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Data quality: cinco regras, cada uma com a contagem e a decisão
# MAGIC
# MAGIC | # | Regra | Se violar | Por quê |
# MAGIC |---|---|---|---|
# MAGIC | 1 | **Chave**: `data_cotacao` não nula, e cada data aparece **uma vez por extração** | o Job **falha** | sem chave não há `MERGE`; data repetida no mesmo arquivo quer dizer que a API ou a conversão de data quebrou |
# MAGIC | 2 | **Valor**: `valor_brl` não nulo e maior que zero | a linha **sai** da Silver | não existe cotação zero ou negativa, e um valor que não converte não serve para nenhuma conta |
# MAGIC | 3 | **Data**: não está no futuro e não cai em sábado ou domingo | o Job **falha** | o perfil mostra zero fins de semana; se aparecer, é quase certo que a data foi lida como `MM/dd` |
# MAGIC | 4 | **Faixa**: `valor_brl` entre 1 e 15 | a linha fica **marcada** (`dq_fora_da_faixa`); a Gold **não usa** | a faixa sai do perfil (2,57 a 6,21). Fica na Silver para alguém investigar |
# MAGIC | 5 | **Salto**: variação diária acima de 5% (para cima ou para baixo) | a linha fica **marcada** (`dq_salto_diario`) e vai para a Gold | os 3 dias acima de 5% são eventos reais. Marcar deixa fácil achar os dias de crise |

# COMMAND ----------

regras = []   # (regra, linhas que violam, o que acontece)

# regra 1 · chave
chave_nula = tipado.where("data_cotacao IS NULL").count()
repetidas = (tipado.where("data_cotacao IS NOT NULL")
             .groupBy("_arquivo_origem", "data_cotacao").count()
             .where("count > 1").agg(F.coalesce(F.sum(F.col("count") - 1), F.lit(0))).first()[0])
regras.append(("1 · chave nula ou data repetida na mesma extração", chave_nula + repetidas, "o Job falha"))

# regra 2 · valor
valor_ruim = "valor_brl IS NULL OR valor_brl <= 0"
regras.append(("2 · valor nulo, inválido ou <= 0", tipado.where(valor_ruim).count(), "sai da Silver"))
valido = tipado.where(f"NOT ({valor_ruim})")

# regra 3 · data
data_ruim = "data_cotacao > current_date() OR dayofweek(data_cotacao) IN (1, 7)"
regras.append(("3 · data no futuro ou em fim de semana", tipado.where(data_ruim).count(), "o Job falha"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Grão e versão: uma linha por `(série, data)` antes do `MERGE`
# MAGIC Cada extração do ano corrente traz de novo os dias já carregados, então a Bronze tem o mesmo dia em mais de uma
# MAGIC linha. O `MERGE` exige no máximo uma linha da origem por chave. A janela fica com a **extração mais nova** de cada
# MAGIC dia. Só depois disso a variação diária é calculada, com `lag` sobre o dia útil anterior.

# COMMAND ----------

mais_nova = (Window.partitionBy("serie_codigo", "data_cotacao")
                   .orderBy(F.col("extraido_em").desc(), F.col("_arquivo_origem").desc()))
por_data = Window.partitionBy("serie_codigo").orderBy("data_cotacao")

origem = (valido
          .withColumn("_ordem", F.row_number().over(mais_nova))
          .where("_ordem = 1")
          .drop("_ordem")
          .withColumn("variacao_diaria_pct",
                      F.round((F.col("valor_brl") / F.lag("valor_brl").over(por_data) - 1) * 100, 4)
                       .cast("decimal(8,4)"))
          .withColumn("dq_fora_da_faixa", ~F.col("valor_brl").between(1, 15))
          .withColumn("dq_salto_diario", F.coalesce(F.abs("variacao_diaria_pct") > 5, F.lit(False)))
          .withColumn("_atualizado_na_silver", F.current_timestamp())
          .select(*COLUNAS))                    # mesma ordem e mesmos nomes da tabela, ou erro aqui

regras.append(("4 · valor fora da faixa de 1 a 15", origem.where("dq_fora_da_faixa").count(), "marcada; a Gold não usa"))
regras.append(("5 · variação diária acima de 5%",   origem.where("dq_salto_diario").count(),  "marcada; segue para a Gold"))

print(f"Bronze:                 {tipado.count():>6} linhas")
print(f"depois da regra 2:      {valido.count():>6} linhas")
print(f"uma por (série, data):  {origem.count():>6} linhas")

# COMMAND ----------

display(spark.createDataFrame(regras, "regra STRING, linhas_que_violam LONG, o_que_acontece STRING"))

# COMMAND ----------

display(origem.where("dq_salto_diario OR dq_fora_da_faixa")
              .select("serie", "data_cotacao", "valor_brl", "variacao_diaria_pct", "dq_salto_diario", "dq_fora_da_faixa")
              .orderBy("data_cotacao"))

# COMMAND ----------

falhas = {r: n for r, n, acao in regras if acao == "o Job falha" and n > 0}
if falhas:
    raise ValueError(f"regras que fazem o Job falhar foram violadas: {falhas}")
duplicadas = origem.groupBy("serie_codigo", "data_cotacao").count().where("count > 1").count()
if duplicadas:
    raise ValueError(f"{duplicadas} chaves repetidas na origem do MERGE")
print("regras 1 e 3: nenhuma violação. Chave única na origem do MERGE.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · MERGE
# MAGIC
# MAGIC | A origem traz | A Silver tem | O que acontece |
# MAGIC |---|---|---|
# MAGIC | uma `(série, data)` nova | nada | `WHEN NOT MATCHED` → **INSERT** |
# MAGIC | a `(série, data)`, de uma extração **mais nova** e com **valor diferente** | a versão anterior | **UPDATE**: o Banco Central revisou |
# MAGIC | a `(série, data)`, mesma extração, ou mais nova com o mesmo valor | a `(série, data)` | casa, mas a condição é falsa → **nada** |
# MAGIC
# MAGIC Por que a condição tem as duas partes: a API não tem campo de revisão, então a versão é o dia da extração. Só
# MAGIC `s.extraido_em > t.extraido_em` faria toda extração diária do ano corrente reescrever ~250 linhas sem nada ter
# MAGIC mudado. Com a comparação do valor, só uma revisão de verdade atualiza, e `extraido_em` passa a querer dizer
# MAGIC "o dia em que este valor apareceu".
# MAGIC
# MAGIC `<=>` é a igualdade que trata nulo como valor: a variação do primeiro dia do escopo é nula nos dois lados.

# COMMAND ----------

def merge_cotacoes(df):
    df.createOrReplaceTempView("origem")
    return spark.sql(f"""
        MERGE INTO {SILVER} AS t
        USING origem AS s
        ON t.serie_codigo = {int(CODIGO)} AND t.serie_codigo = s.serie_codigo AND t.data_cotacao = s.data_cotacao
        WHEN MATCHED AND s.extraido_em > t.extraido_em
                     AND NOT (s.valor_brl <=> t.valor_brl AND s.variacao_diaria_pct <=> t.variacao_diaria_pct)
          THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

primeiro = merge_cotacoes(origem)
display(primeiro)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 · Idempotência: o mesmo `MERGE`, de novo
# MAGIC Mesma origem, segunda vez. Toda `(série, data)` casa, nenhuma chega com extração mais nova: **zero linhas**.
# MAGIC Se não der zero, o notebook falha. Em toda execução do Job fica a prova.

# COMMAND ----------

segundo = merge_cotacoes(origem).first()
display(spark.createDataFrame([segundo]))
if segundo.num_affected_rows != 0:
    raise ValueError(f"o 2º MERGE mexeu em {segundo.num_affected_rows} linhas: não é idempotente")
print("2º MERGE: num_affected_rows = 0")

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {SILVER}")
        .select("version", "timestamp", "operation",
                F.col("operationMetrics")["numTargetRowsInserted"].alias("inseridas"),
                F.col("operationMetrics")["numTargetRowsUpdated"].alias("atualizadas"))
        .orderBy(F.desc("version")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7 · Conferências
# MAGIC A Silver tem que ter, para esta série, exatamente uma linha por data válida da Bronze: datas distintas da Bronze,
# MAGIC menos as que a regra 2 tirou.

# COMMAND ----------

conf = spark.sql(f"""
    SELECT '{NOME}'                                                         AS serie,
           (SELECT count(*) FROM {BRONZE})                                  AS linhas_na_bronze,
           {valido.select("data_cotacao").distinct().count()}               AS datas_validas_na_bronze,
           count(*)                                                         AS linhas_na_silver,
           count(DISTINCT data_cotacao)                                     AS datas_distintas,
           count_if(data_cotacao IS NULL OR valor_brl IS NULL)              AS chave_ou_valor_nulo,
           min(data_cotacao)                                                AS primeira_data,
           max(data_cotacao)                                                AS ultima_data
    FROM {SILVER}
    WHERE serie_codigo = {int(CODIGO)}
""")
display(conf)
c = conf.first()
if not (c.datas_validas_na_bronze == c.linhas_na_silver == c.datas_distintas and c.chave_ou_valor_nulo == 0):
    raise ValueError(f"Silver não bate com a Bronze: {c}")
print(f"bate: {c.linhas_na_silver} dias na Silver = {c.datas_validas_na_bronze} datas válidas na Bronze")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8 · Escopo, por escrito, com as contagens
# MAGIC - **Período:** de 02/01/2015 (`ano_inicio = 2015`) até a última cotação publicada. Na extração de 11/12/2026:
# MAGIC   **2.996 dias úteis por série, 5.992 linhas na Silver**. Antes de 2015 fica fora: o projeto olha a década que
# MAGIC   vai da crise de 2015 à pandemia e aos dias atuais, e não precisa de mais para responder a pergunta.
# MAGIC - **Séries:** só a PTAX de compra e de venda do dólar. Outras moedas cabem no mesmo desenho (uma entrada em `SERIES`).
# MAGIC - **Linhas tiradas:** só as da regra 2 (0 na extração de 11/12/2026). **Marcadas:** regra 4 (0) e regra 5 (3 por série).

# COMMAND ----------

display(spark.sql(f"""
    SELECT serie, year(data_cotacao) AS ano, count(*) AS dias_uteis,
           count_if(dq_salto_diario) AS saltos_acima_5pct, count_if(dq_fora_da_faixa) AS fora_da_faixa
    FROM {SILVER}
    GROUP BY ALL
    ORDER BY serie, ano
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Recomeçar do zero (só se precisar)
# MAGIC A Silver não tem checkpoint: é derivada da Bronze inteira. Apagar e rodar de novo, uma vez por série, reconstrói tudo.

# COMMAND ----------

# spark.sql(f"DROP TABLE IF EXISTS {SILVER}")
