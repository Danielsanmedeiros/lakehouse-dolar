# Databricks notebook source
# MAGIC %md
# MAGIC # 01_bronze_ingestao · qualquer série do dólar, da API do Banco Central até a Bronze
# MAGIC
# MAGIC **Lakehouse do Dólar · projeto final**
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Parâmetros** | `serie` (código SGS: `1` venda ou `10813` compra) · `ano_inicio` · `extrair` (`sim` ou `nao`) · `catalogo` |
# MAGIC | **Entra** | API SGS do Banco Central: `api.bcb.gov.br/dados/serie/bcdata.sgs.<código>/dados` |
# MAGIC | **Sai** | `landing/sgs/<série>/ano=AAAA/extraido_em=AAAA-MM-DD.json` e `<catalogo>.bronze.<série>_raw` |
# MAGIC | **Memória** | `checkpoints/sgs/<série>`: um checkpoint por série |
# MAGIC | **Regra** | **um notebook de Bronze para o tópico.** Série nova = nova entrada em `SERIES`, nunca um notebook copiado |
# MAGIC
# MAGIC A **fatia** da API é a série. O código SGS decide a landing, o checkpoint e a tabela: ninguém escolhe caminho à mão.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · O contrato da API (lido na documentação e testado antes de codificar)
# MAGIC
# MAGIC | | API SGS do Banco Central |
# MAGIC |---|---|
# MAGIC | chave | **não tem**: API pública, nenhum segredo para guardar |
# MAGIC | formato | `formato=json` devolve um **array** `[{"data": "02/01/2015", "valor": "2.6929"}, ...]` |
# MAGIC | datas | texto `dd/MM/aaaa`, nos parâmetros e na resposta |
# MAGIC | valor | **texto** com ponto decimal (`"5.7407"`), não número |
# MAGIC | limite por pedido | séries diárias aceitam **no máximo 10 anos** por consulta. Pedir 2010 a 2025 devolve `406` com a mensagem *"O sistema aceita uma janela de consulta de, no máximo, 10 anos"* |
# MAGIC | paginação | não tem: a janela inteira vem de uma vez |
# MAGIC | total | a API **não informa** quantos registros a janela tem. A conferência é pela contagem do que veio (seção 2) |
# MAGIC | id estável | a **data** dentro da série: o par `(série, data)` |
# MAGIC | última atualização | **não tem** campo de revisão. A versão é a data da extração (ver o README) |
# MAGIC
# MAGIC Por isso a extração é **um pedido por ano**: fica longe do limite de 10 anos, gera arquivos pequenos (~250
# MAGIC cotações) e deixa os anos fechados quietos.

# COMMAND ----------

import json
import os
import time
from datetime import date, datetime

import requests
from pyspark.sql import functions as F

SERIES = {
    "1":     {"nome": "dolar_venda",  "descricao": "Dólar americano, taxa de câmbio livre, PTAX venda (R$/US$), diária"},
    "10813": {"nome": "dolar_compra", "descricao": "Dólar americano, taxa de câmbio livre, PTAX compra (R$/US$), diária"},
}
API = "https://api.bcb.gov.br/dados/serie/bcdata.sgs.{codigo}/dados"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Os parâmetros: por que cada um existe
# MAGIC
# MAGIC | Parâmetro | O que ele muda | Por que é parâmetro, e não constante |
# MAGIC |---|---|---|
# MAGIC | `serie` | a API, a landing, o checkpoint e a tabela: tudo sai dele | Um notebook atende as duas séries. No Job, cada task passa a sua em `base_parameters`. |
# MAGIC | `ano_inicio` | o primeiro ano pedido à API | Escopo do projeto. É parâmetro **do Job**: vale para as duas séries de uma vez. |
# MAGIC | `extrair` | chamar a API, ou só carregar o que já está na landing | `nao` serve para reprocessar a Bronze sem baixar de novo, e para rodar com a API fora do ar. |
# MAGIC | `catalogo` | onde tudo é gravado | `cambio` por padrão; `workspace` para quem não pode criar catálogo. |
# MAGIC
# MAGIC Quem vence: `parâmetro do Job` **>** `base_parameters` da task **>** default do widget.

# COMMAND ----------

dbutils.widgets.dropdown("serie", "1", list(SERIES))
dbutils.widgets.text("ano_inicio", "2015")
dbutils.widgets.dropdown("extrair", "sim", ["sim", "nao"])
dbutils.widgets.text("catalogo", "cambio")

CODIGO     = dbutils.widgets.get("serie")
ANO_INICIO = int(dbutils.widgets.get("ano_inicio"))
EXTRAIR    = dbutils.widgets.get("extrair") == "sim"
CATALOGO   = dbutils.widgets.get("catalogo")

cfg     = SERIES[CODIGO]
NOME    = cfg["nome"]
HOJE    = date.today()
LANDING = f"/Volumes/{CATALOGO}/bronze/landing/sgs/{NOME}"        # sgs/dolar_venda, sgs/dolar_compra
CKPT    = f"/Volumes/{CATALOGO}/bronze/checkpoints/sgs/{NOME}"    # um checkpoint POR SÉRIE
TABELA  = f"{CATALOGO}.bronze.{NOME}_raw"                          # dolar_venda_raw, dolar_compra_raw

print(f"serie={CODIGO} ({NOME})  anos={ANO_INICIO}..{HOJE.year}  extrair={EXTRAIR}")
print(f"  {API.format(codigo=CODIGO)}\n  -> {LANDING}/ano=AAAA/extraido_em={HOJE}.json\n  -> {TABELA}\n  ckpt {CKPT}")

# COMMAND ----------

for c in [f"CREATE CATALOG IF NOT EXISTS {CATALOGO}",
          f"CREATE SCHEMA  IF NOT EXISTS {CATALOGO}.bronze",
          f"CREATE VOLUME  IF NOT EXISTS {CATALOGO}.bronze.landing",
          f"CREATE VOLUME  IF NOT EXISTS {CATALOGO}.bronze.checkpoints"]:
    spark.sql(c)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Extração: API → landing, conferida
# MAGIC
# MAGIC Cada ano vira **um arquivo**, gravado byte a byte como a API mandou, numa pasta `ano=AAAA/` com o dia da
# MAGIC extração no nome. Antes de gravar, três conferências contra a resposta:
# MAGIC
# MAGIC 1. a resposta é um **array** de `{data, valor}` (se a API devolve um objeto de erro, nada é gravado);
# MAGIC 2. **todas as datas estão dentro da janela** pedida;
# MAGIC 3. **nenhuma data repete**.
# MAGIC
# MAGIC Depois de gravar, o arquivo é **relido** e a contagem tem que bater com o que veio. No fim, a última data recebida
# MAGIC é comparada com o endpoint `/ultimos/1` da própria API: se a API tem uma cotação mais nova do que a que gravamos,
# MAGIC algo ficou para trás.
# MAGIC
# MAGIC **O que é pulado.** Um ano fechado (anterior ao atual) que já tem arquivo na landing não é pedido de novo: o
# MAGIC passado do câmbio não muda. O ano corrente é pedido **uma vez por dia**; se o arquivo de hoje já existe, a
# MAGIC extração não o sobrescreve, porque o Auto Loader não relê um arquivo regravado com o mesmo nome (a landing e a
# MAGIC Bronze ficariam diferentes).

# COMMAND ----------

def chamar(url, params, tentativas=5):
    for i in range(tentativas):
        r = requests.get(url, params=params, headers={"Accept": "application/json"}, timeout=60)
        if r.status_code == 429 or r.status_code >= 500:
            print(f"  {r.status_code}, nova tentativa em {2 ** i}s")
            time.sleep(2 ** i)
            continue
        r.raise_for_status()          # 400/404/406: o pedido está errado, tentar de novo não resolve
        return r
    r.raise_for_status()


def janela_do_ano(ano):
    inicio = date(ano, 1, 1)
    fim = HOJE if ano == HOJE.year else date(ano, 12, 31)
    return inicio, fim


def arquivos_do_ano(ano):
    pasta = f"{LANDING}/ano={ano}"
    return sorted(os.listdir(pasta)) if os.path.isdir(pasta) else []


def extrair_ano(ano):
    destino = f"{LANDING}/ano={ano}/extraido_em={HOJE.isoformat()}.json"
    ja_tem = arquivos_do_ano(ano)
    if ano < HOJE.year and ja_tem:
        return {"ano": ano, "situacao": "ano fechado, já na landing", "recebidos": None, "gravados": None}
    if os.path.basename(destino) in ja_tem:
        return {"ano": ano, "situacao": "já extraído hoje", "recebidos": None, "gravados": None}

    inicio, fim = janela_do_ano(ano)
    params = {"formato": "json",
              "dataInicial": inicio.strftime("%d/%m/%Y"),
              "dataFinal":   fim.strftime("%d/%m/%Y")}
    resposta = chamar(API.format(codigo=CODIGO), params)

    dados = resposta.json()
    if not isinstance(dados, list) or (dados and not {"data", "valor"} <= set(dados[0])):
        raise ValueError(f"resposta inesperada: {str(dados)[:200]}")
    datas = [datetime.strptime(d["data"], "%d/%m/%Y").date() for d in dados]
    fora = [d for d in datas if not inicio <= d <= fim]
    if fora:
        raise ValueError(f"{len(fora)} datas fora da janela {inicio}..{fim}: {fora[:3]}")
    if len(set(datas)) != len(datas):
        raise ValueError(f"a API devolveu datas repetidas: {len(datas) - len(set(datas))}")

    os.makedirs(os.path.dirname(destino), exist_ok=True)
    with open(destino, "wb") as f:
        f.write(resposta.content)
    with open(destino, "rb") as f:
        gravados = len(json.load(f))
    if gravados != len(dados):
        raise ValueError(f"vieram {len(dados)}, o arquivo relido tem {gravados}")
    return {"ano": ano, "situacao": "extraído", "recebidos": len(dados), "gravados": gravados,
            "primeira": str(min(datas)) if datas else None, "ultima": str(max(datas)) if datas else None}


def extrair_tudo():
    log, falhas = [], []
    for ano in range(ANO_INICIO, HOJE.year + 1):
        try:
            r = extrair_ano(ano)
            log.append(r)
            n = r["recebidos"]
            print(f"✓ {ano}  {r['situacao']:<28} {'' if n is None else n:>5}")
        except Exception as erro:
            falhas.append((ano, str(erro)))
            print(f"✗ {ano}  {erro}")
        time.sleep(0.5)
    if falhas:
        raise Exception(f"{len(falhas)} ano(s) falharam: {falhas}")
    return log

# COMMAND ----------

if EXTRAIR:
    log = extrair_tudo()
    extraidos = [r for r in log if r["situacao"] == "extraído"]
    total = sum(r["recebidos"] for r in extraidos)
    print(f"\n{len(extraidos)} arquivo(s) novo(s), {total} cotações recebidas e conferidas")
else:
    log = []
    print("extrair=nao: usando o que já está na landing")

# COMMAND ----------

# MAGIC %md
# MAGIC **Conferência com a API:** a cotação mais nova que a API publica tem que ser a última data da landing.

# COMMAND ----------

ultima_api = chamar(f"{API.format(codigo=CODIGO)}/ultimos/1", {"formato": "json"}).json()[0]
ultima_api_data = datetime.strptime(ultima_api["data"], "%d/%m/%Y").date()

ultima_landing = None
for ano in range(HOJE.year, ANO_INICIO - 1, -1):
    arqs = arquivos_do_ano(ano)
    if arqs:
        with open(f"{LANDING}/ano={ano}/{arqs[-1]}", "rb") as f:
            dados = json.load(f)
        if dados:
            ultima_landing = max(datetime.strptime(d["data"], "%d/%m/%Y").date() for d in dados)
            break

print(f"API, /ultimos/1:  {ultima_api_data}  valor {ultima_api['valor']}")
print(f"landing, última:  {ultima_landing}")
if EXTRAIR and ultima_landing != ultima_api_data:
    raise ValueError("a landing não tem a cotação mais nova da API")
print("bate" if ultima_landing == ultima_api_data else "não bate (extrair=nao: a landing pode estar atrasada)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Carga: landing → Bronze (Auto Loader)
# MAGIC
# MAGIC - `multiLine = true`: cada arquivo é **um** array JSON. Com array na raiz, o Spark transforma **cada elemento numa
# MAGIC   linha**: a Bronze já fica com 1 linha = 1 cotação de 1 extração.
# MAGIC - `schemaHints` com `data` e `valor` como `STRING`: a Bronze guarda **como veio**. Converter é trabalho da Silver.
# MAGIC - `partitionColumns = ano`: a pasta `ano=AAAA` vira coluna.
# MAGIC - `_ingested_at` e `_source_file`: de onde e quando cada linha entrou. O `_source_file` carrega o
# MAGIC   `extraido_em`, que a Silver usa como versão.
# MAGIC - O checkpoint lembra os arquivos já lidos: rodar de novo carrega **zero** linhas.

# COMMAND ----------

def carregar_bronze(landing, tabela, ckpt):
    antes = spark.table(tabela).count() if spark.catalog.tableExists(tabela) else 0
    (
        spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("multiLine", "true")
            .option("cloudFiles.schemaLocation", f"{ckpt}/_schema")
            .option("cloudFiles.schemaHints", "data STRING, valor STRING")
            .option("cloudFiles.partitionColumns", "ano")
            .load(landing + "/")
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source_file", F.col("_metadata.file_path"))
        .writeStream
            .option("checkpointLocation", ckpt)
            .trigger(availableNow=True)
            .toTable(tabela)
    ).awaitTermination()

    total = spark.table(tabela).count()
    print(tabela)
    print(f"  nesta execução:  {total - antes} linhas")
    print(f"  total na tabela: {total} linhas")
    return total - antes


carregar_bronze(LANDING, TABELA, CKPT)
spark.sql(f"COMMENT ON TABLE {TABELA} IS '{cfg['descricao']}. SGS {CODIGO}. Uma linha por cotação e por extração, como a API mandou (texto)'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Conferências
# MAGIC Cada arquivo da landing tem que estar inteiro na Bronze: mesma contagem, arquivo por arquivo.

# COMMAND ----------

no_arquivo = []
for ano in range(ANO_INICIO, HOJE.year + 1):
    for nome in arquivos_do_ano(ano):
        caminho = f"{LANDING}/ano={ano}/{nome}"
        with open(caminho, "rb") as f:
            no_arquivo.append((caminho, ano, len(json.load(f))))

landing_df = spark.createDataFrame(no_arquivo, "arquivo STRING, ano INT, na_landing LONG")
bronze_df = (spark.table(TABELA)
             .groupBy(F.regexp_replace("_source_file", "^dbfs:", "").alias("arquivo"))
             .agg(F.count("*").alias("na_bronze")))

conferencia = (landing_df.join(bronze_df, "arquivo", "left")
               .withColumn("bate", F.col("na_landing") == F.coalesce(F.col("na_bronze"), F.lit(0)))
               .orderBy("arquivo"))
display(conferencia)

nao_batem = conferencia.where("NOT bate").count()
if nao_batem:
    raise ValueError(f"{nao_batem} arquivo(s) da landing não batem com a Bronze")
print(f"{len(no_arquivo)} arquivos, {sum(n for _, _, n in no_arquivo)} cotações na landing: todos batem com a Bronze")

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {TABELA}")
        .select("version", "timestamp", "operation",
                F.col("operationMetrics")["numOutputRows"].alias("linhas_gravadas")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Recomeçar do zero (só se precisar)
# MAGIC Tabela e checkpoint andam juntos: apagar um sem o outro deixa a Bronze vazia ou duplicada. Tire o `#` para rodar.

# COMMAND ----------

# spark.sql(f"DROP TABLE IF EXISTS {TABELA}"); dbutils.fs.rm(CKPT, recurse=True)
