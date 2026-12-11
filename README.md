# Lakehouse do Dólar

Projeto final do curso **Lakehouse Sísmico**: um lakehouse no Databricks Free Edition que leva a cotação do dólar
da API do Banco Central até respostas prontas na camada Gold.

Primeiro run completo do Job em 11/12/2026: 6 tasks verdes, 2m20s, todas as conferências batendo.

## A pergunta

> **Como o dólar se comportou frente ao real desde 2015? Em que anos e meses ele mais subiu ou caiu, quando
> ficou mais volátil, e qual é a diferença entre a PTAX de compra e a de venda?**

## A API

**SGS (Sistema Gerenciador de Séries Temporais) do Banco Central do Brasil**: pública e sem chave.

```
GET https://api.bcb.gov.br/dados/serie/bcdata.sgs.{codigo}/dados?formato=json&dataInicial=dd/MM/aaaa&dataFinal=dd/MM/aaaa
→ [{"data": "02/01/2015", "valor": "2.6929"}, ...]
```

| Série (a "fatia") | Código SGS | O que é |
|---|---|---|
| `dolar_venda` | `1` | Taxa de câmbio livre, dólar americano, PTAX **venda**, diária (R$/US$) |
| `dolar_compra` | `10813` | Taxa de câmbio livre, dólar americano, PTAX **compra**, diária (R$/US$) |

O que a documentação e os testes mostraram antes de codificar:

- **Limite:** séries diárias aceitam no máximo **10 anos por consulta**. Pedir 2010–2025 devolve `406`. Por isso
  a extração faz **um pedido por ano**.
- **Sem paginação e sem total:** a janela vem inteira, e a API não informa quantos registros ela tem. A
  conferência é pela contagem do que veio, mais o endpoint `/ultimos/1`.
- **Tudo é texto:** `data` em `dd/MM/aaaa` e `valor` com ponto decimal, entre aspas.
- **Sem campo de revisão:** não existe "última atualização" (ver **Versão**, abaixo).
- **Volume:** ~250 cotações por série e por ano. Com 2015–2026, são 2.996 por série: cabe com folga na cota do
  Free Edition.

## O desenho das camadas

```mermaid
flowchart LR
    API["API SGS<br/>Banco Central"] -->|"1 pedido por ano<br/>conferido"| L["landing (volume)<br/>sgs/&lt;série&gt;/ano=AAAA/<br/>extraido_em=AAAA-MM-DD.json"]
    L -->|"Auto Loader<br/>1 checkpoint por série"| B["bronze<br/>dolar_venda_raw<br/>dolar_compra_raw"]
    B -->|"tipos, 5 regras de DQ<br/>MERGE por (série, data)"| S["silver<br/>cotacoes_dolar"]
    S -->|"CREATE OR REPLACE<br/>+ conferência"| G["gold<br/>dolar_mensal<br/>dolar_anual<br/>spread_compra_venda_mensal"]
```

| Camada | Objeto | Grão | Notebook |
|---|---|---|---|
| estrutura | catálogo `cambio`, schemas `bronze`/`silver`/`gold`, volumes `bronze.landing` e `bronze.checkpoints` | n/a | `00_estrutura` |
| landing | `/Volumes/cambio/bronze/landing/sgs/<série>/ano=AAAA/extraido_em=AAAA-MM-DD.json` | 1 arquivo = 1 ano de 1 série, numa extração | `01_bronze_ingestao` |
| bronze | `cambio.bronze.dolar_venda_raw`, `cambio.bronze.dolar_compra_raw` | 1 linha = 1 cotação de 1 extração, em texto, como veio | `01_bronze_ingestao` |
| silver | `cambio.silver.cotacoes_dolar` | 1 linha = 1 série × 1 dia útil, na versão mais nova | `02_silver` |
| gold | `cambio.gold.dolar_mensal` | 1 linha = 1 série × 1 mês | `03_gold` |
| gold | `cambio.gold.dolar_anual` | 1 linha = 1 série × 1 ano | `03_gold` |
| gold | `cambio.gold.spread_compra_venda_mensal` | 1 linha = 1 mês | `03_gold` |

A Bronze é **um notebook só**: o widget `serie` (código SGS) decide a landing, o checkpoint e a tabela. Série nova
é uma entrada no dicionário `SERIES`, e não um notebook copiado.

## As decisões

| Decisão | Escolha | Por quê |
|---|---|---|
| **Fatia** | a série SGS (`1`, `10813`) | é o recorte natural da API: cada série é uma URL |
| **Grão da Silver** | uma linha por série e por dia útil | é a unidade que a API publica |
| **Chave** | `(serie_codigo, data_cotacao)` | o SGS não tem id; dentro de uma série, a data é única e estável |
| **Versão** | `extraido_em`, o dia da extração, tirado do nome do arquivo da landing | a API não tem campo de última atualização. O `MERGE` só atualiza se a extração é **mais nova** e o **valor mudou** (`s.extraido_em > t.extraido_em AND NOT (s.valor_brl <=> t.valor_brl AND ...)`). Assim, `extraido_em` quer dizer "o dia em que este valor apareceu", e a extração diária do ano corrente não reescreve ~250 linhas que não mudaram |
| **Tipos** | `DATE` com formato explícito `dd/MM/yyyy`; `DECIMAL(10,4)` | sem formato, `02/01` pode virar 1º de fevereiro; `DOUBLE` traria erro de ponto flutuante e a soma da Gold não bateria com a da Silver no último dígito |
| **Escopo** | de 02/01/2015 (`ano_inicio`) até a última cotação publicada | a década da crise de 2015, da pandemia e dos dias atuais. Na extração de **11/12/2026**: **2.996 dias por série, 5.992 linhas na Silver**; nenhuma linha removida pelas regras |
| **O que é extraído de novo** | ano fechado com arquivo na landing: nunca. Ano corrente: uma vez por dia | o passado do câmbio não muda. O Auto Loader não relê arquivo regravado com o mesmo nome, então o arquivo de hoje não é sobrescrito |
| **Gold** | `CREATE OR REPLACE` inteira; sem as linhas `dq_fora_da_faixa` | pequena e derivada, refazer é mais simples que incrementar |
| **Séries juntas** | a `serie` fica no grão da Gold | somar compra com venda não quer dizer nada (como as fontes nas aulas) |

## Data quality (Silver)

As regras saíram do perfil do dado (seção 2 do `02_silver`): de 2015 a 2026 a PTAX ficou entre **2,57 e 6,21**,
nunca teve cotação em fim de semana, e a maior variação de um dia foi **+9,19%**.

| # | Regra | Se violar | Linhas que violam (11/12/2026) |
|---|---|---|---|
| 1 | chave: data não nula e sem repetição dentro da mesma extração | **o Job falha** | 0 |
| 2 | valor não nulo e maior que zero | a linha **sai** da Silver | 0 |
| 3 | data não está no futuro e não cai em sábado/domingo | **o Job falha** | 0 |
| 4 | valor entre 1 e 15 R$/US$ | **marcada** (`dq_fora_da_faixa`); a Gold não usa | 0 |
| 5 | variação diária acima de 5%, para cima ou para baixo | **marcada** (`dq_salto_diario`); segue para a Gold | **3 por série** |
| 6 | compra nunca acima da venda (checada na Gold, com as duas séries) | **o Job falha** | 0 |

A regra 5 é o caso da profundidade negativa da aula 3: **salto grande não é erro**. Os 3 dias marcados são
25/09/2015 (−5,89%), 18/05/2017 (+8,79%, dia seguinte à divulgação da delação da JBS) e 26/10/2026 (+9,19%).
Removê-los apagaria os dias mais importantes da série. Por isso eles são marcados, e não removidos.

## Conferências

| Onde | O que é conferido | Esperado (11/12/2026) |
|---|---|---|
| landing × API | por arquivo: array válido, datas dentro da janela, sem data repetida, arquivo relido = recebido; última data da landing = `/ultimos/1` da API | 12 arquivos e 2.996 cotações por série; última = 11/12/2026 |
| bronze × landing | arquivo por arquivo, linhas na Bronze = linhas no arquivo | 2.996 por série |
| silver × bronze | datas válidas e distintas da Bronze = linhas da Silver; nenhuma chave nula | 2.996 por série |
| idempotência | o `MERGE` roda **duas vezes** no notebook; o 2º tem que dar `num_affected_rows = 0`, senão o Job falha | 1º: 2.996 inseridas · 2º: 0 |
| gold × silver | por série: dias e **soma das cotações** iguais na Silver, em `dolar_mensal` e em `dolar_anual`; dias do spread = datas com as duas séries | 2.996 dias por série; 2.996 no spread |

Toda conferência que não bate faz o notebook falhar: um Job verde é um Job conferido.

## As respostas (PTAX venda, extração de 11/12/2026)

| Ano | Variação no ano | Volatilidade diária | Máxima do ano |
|---|---|---|---|
| 2015 | **+45,0%** (contra a abertura) | 1,21% | 4,1949 em 24/09 |
| 2016 | −16,5% | 1,06% | 4,1558 em 21/01 |
| 2017 | +1,5% | 0,82% | 3,3807 em 18/05 |
| 2018 | +17,1% | 0,86% | 4,1879 em 14/09 |
| 2019 | +4,0% | 0,70% | 4,2602 em 27/11 |
| 2020 | **+28,9%** | **1,28%** | 5,9372 em 14/05 |
| 2021 | +7,4% | 0,93% | 5,8397 em 09/03 |
| 2022 | −6,5% | 1,01% | 5,7042 em 06/01 |
| 2023 | −7,2% | 0,74% | 5,4459 em 04/01 |
| 2024 | **+27,9%** | 0,70% | 6,1991 em 27/12 |
| 2025 | −11,1% | 0,65% | **6,2086 em 02/01** (máxima da série) |
| 2026 (até 11/12) | +4,3% | 0,99% | 5,9708 em 23/11 |

- **Maiores altas mensais:** mar/2020 (+15,6%, início da pandemia), mar/2015 (+11,5%), jun/2022 (+10,8%), ago/2018 (+10,1%).
- **Maiores quedas mensais:** jun/2016 (−10,7%), mar/2016 (−10,6%), mar/2022 (−7,8%), nov/2020 (−7,6%).
- **Compra × venda:** a diferença média é de **R$ 0,0006 por dólar (~0,01%)**, e a compra nunca passou da venda.

## O Job

`databricks.yml` define o Job `pipeline_dolar` (serverless, sem cluster declarado):

```
estrutura ─┬─ bronze_dolar_venda ── silver_dolar_venda ──┐
           └─ bronze_dolar_compra ───────────────────── silver_dolar_compra ── gold
```

- **Parâmetros do Job** (valem para todas as tasks): `catalogo` = `cambio`, `ano_inicio` = `2015`, `extrair` = `sim`.
- **Parâmetro da task** (`base_parameters`): `serie` = `1` ou `10813`. Ele não fica no Job, porque parâmetro do Job
  sobrescreve o da task.
- `silver_dolar_compra` espera `silver_dolar_venda`: as duas fazem `MERGE` na mesma tabela, uma de cada vez.
- Agendamento em dias úteis às 14h (Brasília), depois da PTAX do dia, **pausado** em `mode: development`.

## Como rodar

1. No Databricks: **Create → Git folder** com a URL deste repositório (credencial do GitHub em *Settings → Linked
   accounts*).
2. No Git folder, abra o `databricks.yml` e use **Deploy**, depois **Run** (ou pela CLI: `databricks bundle deploy`
   e `databricks bundle run pipeline_dolar`).
3. Sem permissão para criar catálogo? Rode com `catalogo = workspace` (*Run now with different parameters*).
4. Para rodar na mão, abra cada notebook em ordem (`00` → `01` com `serie=1` e `serie=10813` → `02` nas duas
   séries, venda primeiro → `03`).

## Segredos

A API do Banco Central não usa chave: **não há segredo neste repositório nem no histórico**. Se uma série futura
precisar de chave, ela vai para um *secret scope* e é lida com `dbutils.secrets.get`, nunca escrita em notebook.

## Estrutura

```
databricks.yml               o Job, versionado
notebooks/00_estrutura.py    catálogo, schemas e volumes
notebooks/01_bronze_ingestao.py  API → landing → Bronze, parametrizado por série
notebooks/02_silver.py       Bronze → Silver: tipos, data quality, MERGE idempotente
notebooks/03_gold.py         Silver → Gold: mensal, anual, spread, conferências e respostas
```

Fonte dos dados: Banco Central do Brasil, SGS, séries 1 e 10813.
