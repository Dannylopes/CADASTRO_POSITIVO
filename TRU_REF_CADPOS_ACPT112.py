# Databricks notebook source
# MAGIC %md
# MAGIC > *Processo de Geração do Arquivo ACPT112 - Retorno do Histórico de Crédito*
# MAGIC
# MAGIC | Camada      | Domínio     | Entidade    |
# MAGIC | ----------  | ----------  | ----------  |
# MAGIC | Serving     | CADPOS      | ACPT112     |
# MAGIC
# MAGIC
# MAGIC > *Histórico de Alterações*
# MAGIC
# MAGIC | Time      | Projeto               | Autor                                   | Data               | Descrição                                                              |
# MAGIC |-----------|-----------------------|-----------------------------------------|--------------------|------------------------------------------------------------------------|
# MAGIC | ESS       | Cadastro Positivo     | Daniel Mota Lopes                       |   25/06/2025       | Desenvolvimento inicial do notebook                                    |
# MAGIC | ESS       | Cadastro Positivo     | xxxxxxxxxxxxxxxxx                       |   xx/xx/xxxx       | xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx                                     |
# MAGIC
# MAGIC ## 📄 Descrição do Arquivo ACPT112
# MAGIC
# MAGIC ### O que é?
# MAGIC O ACPT112 é o arquivo de retorno (D+1) enviado pelos  Gestores de Bancos de Dados (GBDs) às Fontes (Distribuidoras de Gás Natural)
# MAGIC
# MAGIC
# MAGIC ### Finalidade
# MAGIC
# MAGIC - Sua utilidade é informar sobre o processamento do Histórico de Crédito (ACPT111), incluindo sucesso ou erros 
# MAGIC - Ele é essencial para validar o ACPT111 e permitir novos envios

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

# DBTITLE 1,Tabelas Utilizadas
df_ocorrencias = spark.table(f"{LoaderConstants.DEFAULT_CATALOG}.{XMLGeneratorUtility.Parameters.Schemas.SCHEMA.value}.tb_cadpos_codigos_ocorrencias")

# COMMAND ----------

# DBTITLE 1,Processa arquivos XML recebidos
# Instancia o processador de arquivos de entrada.
inbound_processor = XMLInboundProcessor(spark)

# Chama o método que executa todo o fluxo: descriptografia, descompactação, validação e carregamento.
result = inbound_processor.process_inbound_file(
    sg_file_prefix="ACPT112",
    list_explode=["Cli", "Opr"], # list_explode=["Cli", "Opr", "FatSrvCnt"],
    root_node="RtnHstCrd"
)

# COMMAND ----------

# DBTITLE 1,Carrega a tabela raw processada
# Carrega a tabela raw processada APENAS com dados do último processamento
cadpos_schema = inbound_processor.xml_util.Parameters.Schemas.SCHEMA.value
structure = "ACPT112"
raw_table = f"{LoaderConstants.DEFAULT_CATALOG}.{cadpos_schema}.tb_cadpos_{structure.lower()}_raw"

df_temp_raw = spark.table(raw_table)

df_temp_raw = (
    df_temp_raw
    .withColumn(
        "dt_arquivo",
        F.to_date(F.split(F.col("nm_arquivo"), "_").getItem(3), "yyyyMMdd")
    )
)

df_max = (
    df_temp_raw
    .groupBy("CnpjGbd")
    .agg(
        F.max("dt_processamento").alias("dt_max_por_bureau"),
        F.max("dt_arquivo").alias("dt_max_arquivo")         
         )
)

df_acpt112_raw = (
    df_temp_raw
    .join(df_max, on=["CnpjGbd"], how="inner")
    .filter(
        (F.col("dt_processamento") == F.col("dt_max_por_bureau")) &
        (F.col("dt_arquivo") == F.col("dt_max_arquivo"))
        )
    .drop("dt_max_por_bureau", "dt_max_arquivo", "dt_arquivo")
)

# COMMAND ----------

# DBTITLE 1,Grava Ocorrências na tabela de Controle
# -------- NIVEL 1 (ARQUIVO) ----------
df_arquivo = (
    df_acpt112_raw
    .join(df_ocorrencias.alias("ocrn1"), df_acpt112_raw["CdOcr"] == F.col("ocrn1.cd_ocorrencia"), "left")
    .select(
        df_acpt112_raw.CnpjGbd,
        df_acpt112_raw.CnpjIf,
        df_acpt112_raw.NrRms,
        df_acpt112_raw.SeqlRms,
        df_acpt112_raw.DtRms,
        F.lit(None).alias("IdfcCli"),
        F.lit(1).alias("CodNivelOcorrencia"),
        F.lit("arquivo").alias("NivelOcorrencia"),
        df_acpt112_raw.CdOcr.alias("cd_ocorrencia"),
        F.col("ocrn1.ds_ocorrencia")
    )
)

# -------- NIVEL 2 (CLIENTE) ----------
df_cliente = (
    df_acpt112_raw
    .join(df_ocorrencias.alias("ocrcli"), df_acpt112_raw["CdOcrCli"] == F.col("ocrcli.cd_ocorrencia"), "left")
    .select(
        df_acpt112_raw.CnpjGbd,
        df_acpt112_raw.CnpjIf,
        df_acpt112_raw.NrRms,
        df_acpt112_raw.SeqlRms,
        df_acpt112_raw.DtRms,
        df_acpt112_raw.IdfcCli, #df_acpt112_raw.cli_IdfcCli.alias("IdfcCli"),
        F.lit(2).alias("CodNivelOcorrencia"),
        F.lit("cliente").alias("NivelOcorrencia"),
        df_acpt112_raw.CdOcrCli.alias("cd_ocorrencia"),
        F.col("ocrcli.ds_ocorrencia")
    )
)

# -------- NIVEL 3 (OPERAÇÃO) ----------
df_operacao = (
    df_acpt112_raw
    .join(df_ocorrencias.alias("ocropr"), df_acpt112_raw["CdOcrOpr"] == F.col("ocropr.cd_ocorrencia"), "left")
    .select(
        df_acpt112_raw.CnpjGbd,
        df_acpt112_raw.CnpjIf,
        df_acpt112_raw.NrRms,
        df_acpt112_raw.SeqlRms,
        df_acpt112_raw.DtRms,
        df_acpt112_raw.IdfcCli,
        F.lit(3).alias("CodNivelOcorrencia"),
        F.lit("operação").alias("NivelOcorrencia"),
        df_acpt112_raw.CdOcrOpr.alias("cd_ocorrencia"),
        F.col("ocropr.ds_ocorrencia")
    )
)

# -------- NIVEL 4 (FATURA) ----------
df_fatura = (
    df_acpt112_raw
    .join(df_ocorrencias.alias("ocrfat"), df_acpt112_raw["CdOcrFatSrvCnt"] == F.col("ocrfat.cd_ocorrencia"), "left")
    .select(
        df_acpt112_raw.CnpjGbd,
        df_acpt112_raw.CnpjIf,
        df_acpt112_raw.NrRms,
        df_acpt112_raw.SeqlRms,
        df_acpt112_raw.DtRms,
        df_acpt112_raw.IdfcCli,
        F.lit(4).alias("CodNivelOcorrencia"),
        F.lit("fatura").alias("NivelOcorrencia"),
        df_acpt112_raw.CdOcrFatSrvCnt.alias("cd_ocorrencia"),
        F.col("ocrfat.ds_ocorrencia")
    )
)

# -------- UNION ---------
df_union = df_arquivo.unionByName(df_cliente).unionByName(df_operacao).unionByName(df_fatura)

# -------- FILTRO ----------
# EXCLUI REGISTROS SEM CÓDIGO DE OCORRÊNCIA
df_acpt112_controle_ocorrencias = (
    df_union
    .filter(F.col("cd_ocorrencia").isNotNull())
    .withColumn("dt_hr_carga", F.current_timestamp())
    .distinct()
    .orderBy("IdfcCli", "CodNivelOcorrencia")
)

df_acpt112_controle_ocorrencias.write.mode("append").format("delta").saveAsTable(f"{LoaderConstants.DEFAULT_CATALOG}.{XMLGeneratorUtility.Parameters.Schemas.SCHEMA.value}.tb_cadpos_acpt112_controle_ocorrencias")

logger.info(f"Dados gravados na tabela {LoaderConstants.DEFAULT_CATALOG}.{XMLGeneratorUtility.Parameters.Schemas.SCHEMA.value}.cadpos_acpt112_controle_ocorrencias")