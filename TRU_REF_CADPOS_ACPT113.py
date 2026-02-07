# Databricks notebook source
# MAGIC %md
# MAGIC > *Processo de Geração do Arquivo ACPT113 - Contestações*
# MAGIC
# MAGIC | Camada      | Domínio     | Entidade    |
# MAGIC | ----------  | ----------  | ----------  |
# MAGIC | Serving     | CADPOS      | ACPT113     |
# MAGIC
# MAGIC
# MAGIC > *Histórico de Alterações*
# MAGIC
# MAGIC | Time      | Projeto               | Autor                                   | Data               | Descrição                                                              |
# MAGIC |-----------|-----------------------|-----------------------------------------|--------------------|------------------------------------------------------------------------|
# MAGIC | ESS       | Cadastro Positivo     | Daniel Mota Lopes                       |   11/06/2025       | Desenvolvimento inicial do notebook                                    |
# MAGIC | ESS       | Cadastro Positivo     | xxxxxxxxxxxxxxxxx                       |   xx/xx/xxxx       | xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx                                     |
# MAGIC
# MAGIC ## 📄 Descrição do Arquivo ACPT113
# MAGIC
# MAGIC ### O que é?
# MAGIC O ACPT113 é o arquivo de Envio de Contestação, gerado pelos Gestores de Bancos de Dados (GBDs) e enviado às Fontes (Distribuidoras de Gás Natural)
# MAGIC
# MAGIC
# MAGIC ### Finalidade
# MAGIC
# MAGIC - Sua utilidade é permitir ao consumidor questionar informações erroneamente anotadas em seu histórico de crédito no Cadastro Positivo
# MAGIC - O fluxo de envio ocorre diariamente após a primeira contestação
# MAGIC - A Fonte, por sua vez, deve enviar uma resposta via ACPT115
# MAGIC
# MAGIC

# COMMAND ----------

# DBTITLE 1,Carrega o notebook de configuração
# MAGIC %run ../CADASTRO_POSITIVO/XML_GENERATOR/UTILITY/xml_generator_config

# COMMAND ----------

# DBTITLE 1,Carregando o notebook de constantes
# MAGIC %run /Repos/NIE/NIE_DATABRICKS/15-LOADER/LIB/loader_constants

# COMMAND ----------

# DBTITLE 1,Carrega o notebook de utilities
# MAGIC %run ../CADASTRO_POSITIVO/XML_GENERATOR/UTILITY/xml_generator_utility

# COMMAND ----------

# DBTITLE 1,Carrega o notebook de geração de arquivos
# MAGIC %run ../CADASTRO_POSITIVO/XML_GENERATOR/CORE/xml_generator

# COMMAND ----------

# MAGIC %run ../CADASTRO_POSITIVO/XML_GENERATOR/CORE/xml_inbound_processor

# COMMAND ----------

# DBTITLE 1,Criação da Sessão Spark
spark = SparkSession.builder.appName("CadastroPositivo").getOrCreate()

# COMMAND ----------

# DBTITLE 1,Configuração do logging para registrar informações do processamento
logging.basicConfig(level=logging.INFO)           # Define o nível de log para INFO
logger = logging.getLogger(__name__)              # Cria um logger nomeado para a aplicação

# COMMAND ----------

# Instancia o processador de arquivos de entrada.
inbound_processor = XMLInboundProcessor(spark)

# Chama o método que executa todo o fluxo: descriptografia, descompactação, validação e carregamento na tabela raw
result = inbound_processor.process_inbound_file(
    sg_file_prefix="ACPT113",
    list_explode=["Cta"],
    root_node="EnvoCta"
)

# COMMAND ----------

# DBTITLE 1,Tabelas Utilizadas
# TABELAS UTILIZADAS
df_acpt113_raw            = CadPosTableManager.init_table(spark, CadPosTables.TB_CADPOS_ACPT113_RAW)
df_acpt113_hist           = CadPosTableManager.init_table(spark, CadPosTables.TB_CADPOS_ACPT113_CONTESTACOES_HIST)
df_acpt113_controle_hist  = CadPosTableManager.init_table(spark, CadPosTables.TB_CADPOS_ACPT113_CONTESTACOES_CONTROLE_HIST)
df_acpt113_controle       = CadPosTableManager.init_table(spark, CadPosTables.TB_CADPOS_ACPT113_CONTESTACOES_CONTROLE)

# COMMAND ----------

# DBTITLE 1,Ajuste da estrutura do df_acpt113_raw
# AJUSTE DO DF_RAW PARA A ESTRUTURA DA TABELA RAW

# REMOVE AS CHAVES '{}'
df = df_acpt113_raw.withColumn(
    "Cli_clean",
    regexp_replace(col("Cli"), r"[{} ]", "")
).withColumn(
    "Opr_clean",
    regexp_replace(col("Opr"), r"[{} ]", "")
)\
.filter(to_date(col("dt_processamento")) == current_date()) # RETORNA APENA ARQUIVOS QUE FORAM PROCESSADOS HOJE

# QUEBRA O CONTEÚDO DAS COLUNAS CLI E OPR
df = df.withColumn("Cli_arr", split(col("Cli_clean"), ",")) \
       .withColumn("Opr_arr", split(col("Opr_clean"), ","))

# CRIA AS COLUNSA DO SPLIT
df = df.withColumn("Cli_IdfcCli", col("Cli_arr").getItem(0)) \
       .withColumn("Cli_TipCli",  col("Cli_arr").getItem(1)) \
       .withColumn("Opr_NrCtrt",  col("Opr_arr").getItem(0)) \
       .withColumn("Opr_NrFat",   col("Opr_arr").getItem(1))

# CRIA COLUNA QUE NÃO EXISTE NO RAW ENVIADO PELOS BUREAUS
df = df.withColumn("arquivo_processado", lit("S"))
# display(df)

#==========================================================================================
# ARQUIVOS PODEM SER REPROCESSADOS, O QUE FAZ COM QUE A TABELA RAW TENHA VÁRIOS PROCESSAMENTOS
# PARA O MESMO ARQUIVO. A SOLUÇÃO ABAIXO LIMITA A QUANTIDADE DE REGISTROS RETORNADOS

# DEFINE A CHAVE PARA TRAZER APENAS 1 REGISTRO POR CHAVE
key_cols = ["NrUncoCta", "Cli", "CnpjGbd", "NrRms", "nm_arquivo"]

# JANELA PARTICIONADA PELA CHAVE E ORDENADA PELA DATA DE PROCESSAMENTO (DESC), DEPOIS DT_ARQUIVO (DESC)
w = Window.partitionBy([col(c) for c in key_cols]) \
          .orderBy(col("dt_processamento").desc(), col("dt_arquivo").desc())

# CALCULA A ROW_NUMBER E FILTRA APENAS PELA LINHA MAIS RECENTE DA CHAVE
df = df.withColumn("_rn", row_number().over(w)) \
       .filter(col("_rn") == 1) \
       .drop("_rn")
# display(df)
#==========================================================================================

# SELECIONA, ORDENA E MAPEIA OS DADOS (DE-PARA)
df_raw_ajustado = df.select(
    col("CnpjGbd"),
    col("CnpjIf"),
    col("NrRms"),
    col("SeqlRms"),
    col("DtRms"),
    col("NrUncoCta"),
    col("TipCta"),
    col("TsAclt"),
    col("JstCta"),
    col("Cli_TipCli"),
    col("Cli_IdfcCli"),
    col("Opr_NrCtrt"),
    col("Opr_NrFat"),
    col("dt_processamento"),
    col("dt_arquivo"),
    # MAPEAMENTOS CORRIGIDOS
    col("tipo_elemento").alias("nm_arquivo"),
    col("nm_arquivo").alias("arquivo_processado"),
    col("tipo_elemento")
).filter(col("NrUncoCta").isNotNull())\
 .distinct()

# CRIA O TIMESTAMP NO DF
df_acpt113_raw_ts = df_raw_ajustado.withColumn("dt_hr_carga", current_timestamp()).distinct()
# display(df_acpt113_raw_ts)

# COMMAND ----------

# DBTITLE 1,GRAVA OS DADOS DO ÚLTIMO ARQUIVO PROCESSADO NA TABELA DE HISTÓRICO DE ARQUIVOS PROCESSADOS
# GRAVA OS DADOS DO ÚLTIMO ARQUIVO PROCESSADO NA TABELA DE HISTÓRICO DE ARQUIVOS PROCESSADOS, "TB_CADPOS_ACPT113_CONTESTACOES_HIST"
# IMPORTANTE, CASO PRECISEMOS RECUPERAR OS DADOS DE UM ARQUIVO ESPECÍFICO
# ESSA TABELA PODE TER VÁRIOS REGISTROS POR NrUncoCta, POIS AS CONTESTAÇÕES SÃO ENVIADAS ATÉ QUE SE ENCERRE O CASO.

# VERIFICA QUAIS ARQUIVOS JÁ CONSTAM NA TABELA DE HISTÓRICO, PARA QUE NÃO SEJAM INCLUÍDOS
# 'arquivo_processado' É O NOME DO ARQUIVO ENVIADO PELO GBD, POR EXEMPLO: ACPT113_88888888_01010101_20250620_00001.xml
df_arquivos_ja_processados  = df_acpt113_hist.select("arquivo_processado").distinct() 

# RETORNA APENAS REGISTROS DE ARQUIVOS QUE AINDA NÃO FORAM PROCESSADOS
df_novos_registros = df_acpt113_raw_ts.join(
    df_arquivos_ja_processados,
    on="arquivo_processado",
    how="left_anti"
)
# display(df_novos_registros)

# GRAVA NA TABELA DE HISTÓRICO NO MOD APPEND
CadPosTableManager.insert_data(df_novos_registros, CadPosTables.TB_CADPOS_ACPT113_CONTESTACOES_HIST, mode="append")

# COMMAND ----------

# DBTITLE 1,GRAVA APENAS NOVAS CONTESTAÇÕES DO ÚLTIMO ARQUIVO PROCESSADO
# GRAVA APENAS NOVAS CONTESTAÇÕES (REGISTROS) DO ÚLTIMO ARQUIVO PROCESSADO NA 
# TABELA DE CONTROLE DE HISTÓRICO, TB_CADPOS_ACPT113_CONTESTACOES_CONTROLE_HIST
# NOVAS CONTESTAÇÕES SÃO GRAVADAS E RECEBEM O ID_FLUXO = 0 (CONTESTAÇÕES SEM TRATATIVAS)

# CHAVES PARA JOIN
chaves = ["NrUncoCta", "CnpjGbd", "TsAclt", "Cli_IdfcCli"]

# REMOVE DO DATAFRAME CONTESTAÇÕES (REGISTROS) JÁ EXISTENTES NA TABELA DE CONTROLE DE HISTÓRICO.
df_novas_contestacoes = df_raw_ajustado.alias("novas") \
    .join(df_acpt113_controle_hist.select(chaves).dropDuplicates().alias("controle"), on=chaves, how="left_anti")

# SELECIONA COLUNAS E ATRIBUI ID_FLUXO
df_novas_contestacoes = df_novas_contestacoes.select(
    "NrUncoCta",
    "CnpjGbd",
    "TsAclt",
    "Cli_IdfcCli",
    "Cli_TipCli",
    "TipCta",
    "JstCta",
    "Opr_NrCtrt",
    "Opr_NrFat"
).withColumn("ObsCta",          lit(None).cast("string")) \
 .withColumn("CdOcrCta",        lit(None).cast("int")) \
 .withColumn("DT_REC_CTA",      lit(None).cast("date")) \
 .withColumn("DT_STATUS",       lit(None).cast("date")) \
 .withColumn("DT_RESOLUCAO",    lit(None).cast("date")) \
 .withColumn("ID_FLUXO",        lit(0)) \
 .withColumn("DT_HR_CARGA",     current_timestamp())\
 .filter(col("NrUncoCta").isNotNull())\
 .distinct()
# display(df_novas_contestacoes)

# GRAVA OS DADOS
CadPosTableManager.insert_data(df_novas_contestacoes, CadPosTables.TB_CADPOS_ACPT113_CONTESTACOES_CONTROLE_HIST, mode="append")

# COMMAND ----------

# ADICIONADO EM 30/01/2026 PARA ATENDER REQUISITO DO ACPT115
# RECARREGA A TABELA DE HISTÓRICO APÓS ATUALIZAÇÃO, PARA RETORNAR O MAX DTRMS E MAX NRRMS
df_hist_atualizado  = CadPosTableManager.init_table(spark, CadPosTables.TB_CADPOS_ACPT113_CONTESTACOES_HIST)

# DEFINE NA ROW NUMBER 1 O MAIOR NÚMERO DE REMESSA POR CHAVE
janela_remessa = Window.partitionBy(*chaves).orderBy(F.col("NrRms").desc()) # 'CHAVES' JÁ FOI DEFINIDA NA CÉLULA ACIMA

df_info_remessa = df_hist_atualizado \
    .withColumn("rn_remessa", F.row_number().over(janela_remessa)) \
    .filter(F.col("rn_remessa") == 1) \
    .select(*chaves, "DtRms", "NrRms")
# display(df_info_remessa)

# COMMAND ----------

# CRIA A JANELA PARA RETORNAR APENAS O ÚLTIMO REGISTRO DE CADA CONTESTAÇÃO (MAIOR ID_FLUXO)
janela = Window.partitionBy(*chaves).orderBy(col("ID_FLUXO").desc()) # 'chaves' JÁ FOI DEFINIDO NA CÉLULA ACIMA

# RECARREGA A TABELA DE CONTROLE DE HISTÓRICO APÓS A INSERÇÃO DOS NOVOS REGISTROS NO STEP ANTERIOR
df_controle_hist_atualizado  = CadPosTableManager.init_table(spark, CadPosTables.TB_CADPOS_ACPT113_CONTESTACOES_CONTROLE_HIST)

# DATAFRAME COM O ÚLTIMO STATUS DE CADA CONTESTAÇÃO (MAIOR ID_FLUXO)
df_ultimo_status = (
    df_controle_hist_atualizado
    .withColumn("rownum", F.row_number().over(janela))
    .filter(F.col("rownum") == 1)
    .drop("rownum")
)

# ==============================================================================================================
# CORRIGE REGISTROS INCONSISTENTES VINDOS DO ARQUIVO RAW (STRINGS 'null' E VAZIO) E OS CONVERTE PARA NONE (REALMENTE NULL)
column_to_clean = df_ultimo_status.columns
column_cleaned = []

for column in column_to_clean:
    column_transformed = (
        F.when(
            (F.col(column).isNull()) | (F.col(column) == "null") | (F.col(column) == ""),
            F.lit(None).cast(df_ultimo_status.schema[column].dataType) # Converte para o tipo de dado original
        )
        .otherwise(F.col(column))
        .alias(column) # Mantém o nome original da coluna
    )
    column_cleaned.append(column_transformed)
df_ultimo_status = df_ultimo_status.select(column_cleaned)
# ==============================================================================================================

# ADICIONADO EM 30/01/2026 PARA ATENDER REQUISITO DO ACPT115
df_ultimo_status_com_remessa = df_ultimo_status.alias("status").join(
    df_info_remessa.alias("rms"),
    on=chaves,
    how="left"
).select(
    "NrUncoCta",
    "CnpjGbd",
    "TsAclt",
    "Cli_IdfcCli",
    "Cli_TipCli",
    "TipCta",
    "JstCta",
    "Opr_NrCtrt",
    "Opr_NrFat",
    "ObsCta",
    "CdOcrCta",
    "DT_REC_CTA",
    "DT_STATUS",
    "DT_RESOLUCAO",
    "ID_FLUXO",
    F.col("rms.DtRms").cast("string").alias("DtRms"),
    F.col("rms.NrRms").cast("string").alias("NrRms"),
    "DT_HR_CARGA"
)

# GRAVA A TABELA DE CONTROLE
CadPosTableManager.insert_data(df_ultimo_status_com_remessa, CadPosTables.TB_CADPOS_ACPT113_CONTESTACOES_CONTROLE, mode="overwrite")

# COMMAND ----------

# MAGIC %md
# MAGIC #### Utilização das Tabelas:
# MAGIC - **tb_cadpos_acpt113_raw:** _Tabela raw com o conteúdo 'As Is' dos arquivos enviados pelos bureaus._
# MAGIC
# MAGIC - **tb_cadpos_acpt113_contestacoes_hist:** _Tabela com todo o histórico de arquivos processados, são aplicadas limpeza e padronização básica dos dados._
# MAGIC
# MAGIC - **tb_cadpos_acpt113_contestacoes_cobtrole_hist:** _Tabela com todo o histórico das contestações, nela gravamos as alterações de status no modo append._
# MAGIC
# MAGIC - **tb_cadpos_acpt113_contestacoes_cobtrole:** _Tabela com o último status de cada contestação._
# MAGIC
# MAGIC
# MAGIC #### Sequência do processo:
# MAGIC
# MAGIC - Gravo na tabela raw
# MAGIC
# MAGIC - Gravo na tabela de **HISTÓRICO DE ARQUIVOS** (com todos os registros dos arquivos)
# MAGIC
# MAGIC - Gravo na tabela de **CONTROLE DE HISTÓRICO** com ID_FLUXO = 0 (tabela com o histórico de status de contestações)
# MAGIC
# MAGIC - Gravo na tabela de **CONTROLE** (com o status atual de cada contestação)