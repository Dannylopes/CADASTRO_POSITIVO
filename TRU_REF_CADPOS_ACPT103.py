# Databricks notebook source
# MAGIC %md
# MAGIC > *Processo de Geração do Arquivo ACPT103 - Opt-Out
# MAGIC
# MAGIC | Camada      | Domínio     | Entidade    |
# MAGIC | ----------  | ----------  | ----------  |
# MAGIC | Serving     | CADPOS      | ACPT103     |
# MAGIC
# MAGIC
# MAGIC > *Histórico de Alterações*
# MAGIC
# MAGIC | Time      | Projeto               | Autor                                   | Data               | Descrição                                                              |
# MAGIC |-----------|-----------------------|-----------------------------------------|--------------------|------------------------------------------------------------------------|
# MAGIC | ESS       | Cadastro Positivo     | Daniel Mota Lopes                       |   09/06/2025       | Desenvolvimento inicial do notebook                                    |
# MAGIC | ESS       | Cadastro Positivo     | xxxxxxxxxxxxxxxxx                       |   xx/xx/xxxx       | xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx                                     |
# MAGIC
# MAGIC ## 📄 Descrição do Arquivo ACPT103
# MAGIC
# MAGIC ### O que é?
# MAGIC O ACPT103 é o arquivo de Relação de Cancelamento (Opt-Out), gerado diariamente pelos Gestores de Bancos de Dados (GBDs) e enviado às Fontes (Distribuidoras de Gás Natural) 
# MAGIC
# MAGIC
# MAGIC ### Finalidade
# MAGIC
# MAGIC - Sua utilidade é informar sobre clientes que solicitaram a saída do Cadastro Positivo 
# MAGIC - Este fluxo garante que as Fontes parem de enviar o histórico de crédito e dados cadastrais desses consumidores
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
import builtins
inbound_processor = XMLInboundProcessor(spark)

# Chama o método que executa todo o fluxo: descriptografia, descompactação, validação e carregamento na tabela raw
result = inbound_processor.process_inbound_file(
    sg_file_prefix="ACPT103",
    list_explode=["Cli"],
    root_node="EnvoRlcCncd"
)

# COMMAND ----------

# DBTITLE 1,Define o esquema das tabelas Hist e Opt-out Vigente
# AS TABELAS ABAIXO DEVEM EXISTIR NA PRIMEIRA EXECUÇÃO, POIS SÃO USADAS PARA CONTROLAR O HISTÓRICO
# STATUS ATUAL DE CLIENTES NA RELAÇÃO DE OPT-OUT

# TABELA COM O HISTÓRICO DE OPT-OUT (OPT-OUT E RE-OPT-IN)
schema_hist = StructType([
    StructField("PK_SEQ",             LongType(),       True),
    StructField("ID_CLIENTE",         StringType(),     True),
    StructField("DT_INCLUSAO_OPTOUT", StringType(),     True),
    StructField("DT_SAIDA_OPTOUT",    StringType(),     True),
    StructField("CNPJ_GBD",           StringType(),     True),
    StructField("TIPO_EVENTO",        StringType(),     True),
    StructField("DT_HR_CARGA",        TimestampType(),  True)
])

# TABELA COM O OPT-OUT VIGENTE
schema_vigente = StructType([
    StructField("PK_SEQ",   IntegerType(), True),
    StructField("IDFCCLI",  StringType(), True),
])

# COMMAND ----------

# DBTITLE 1,Tabelas Utilizadas

nome_tabela_raw     = f"{LoaderConstants.DEFAULT_CATALOG}.{XMLGeneratorUtility.Parameters.Schemas.SCHEMA.value}.tb_cadpos_acpt103_raw"
nome_tabela_hist    = f"{LoaderConstants.DEFAULT_CATALOG}.{XMLGeneratorUtility.Parameters.Schemas.SCHEMA.value}.tb_cadpos_acpt103_optout_hist"
nome_tabela_vigente = f"{LoaderConstants.DEFAULT_CATALOG}.{XMLGeneratorUtility.Parameters.Schemas.SCHEMA.value}.tb_cadpos_opt_out"

# # CRIA A TABELA DE HISTÓRICO
create_table_if_not_exists(spark, nome_tabela_hist, schema_hist)
create_table_if_not_exists(spark, nome_tabela_vigente, schema_vigente)

# # CARREGA AS TABELAS RAW, HIST E VIGENTE
df_raw              = spark.table(nome_tabela_raw) # NÃO USA A FUNÇÃO DE CRIAÇÃO DE TABELA POIS FOI CARREGADA/CRIADA ACIMA PELO INBOUND_PROCESSOR
df_hist             = spark.table(nome_tabela_hist) 
df_opt_out_vigente  = spark.table(nome_tabela_vigente)

# display(df_raw.limit(5))
# display(df_hist.limit(5))
# display(df_opt_out_vigente.limit(5))

# COMMAND ----------

# 1. IDENTIFICA CLIENTES NO ARQUIVO RECEBIDO QUE NÃO CONSTAM NO OPT-OUT VIGENTE (NOVOS OPT-OUTs)
df_novos_opt_out = df_raw.alias("raw").join(
    df_opt_out_vigente.alias("vig"),
    col("raw.IdfcCli") == col("vig.IDFCCLI"),
    how="left_anti"
  ).select("IdfcCli", "CnpjGstCnct")
    
# display(df_novos_opt_out.limit(10))
# display(df_novos_opt_out.count())

# COMMAND ----------

# 2. IDENTIFICA CLIENTES QUE SAÍRAM DO OPT-OUT POR NÃO CONSTAREM NA RELAÇÃO ENVIADA NA TABELA RAW (FIZERAM REOPT-IN)
df_saida_opt_out = df_opt_out_vigente.alias("vig").join(
df_raw.alias("raw"),
col("vig.IDFCCLI") == col("raw.IdfcCli"),
how="left_anti"
).select("IdfcCli")

# display(df_saida_opt_out)
# display(df_saida_opt_out.count())

# COMMAND ----------

# CRIA DF COM TODAS AS MOVIMENTAÇÕES DE CLIENTES (INCLUSÃO NO OPT-OUT E RE-OPT-IN) COM DATAS DE INCLUSÃO E SAÍDA.
# # NOVOS CLIENTES NO OPT-OUT 
df_novos_hist = df_novos_opt_out.alias("nvs") \
    .join(df_raw.alias("raw"), col("nvs.IdfcCli") == col("raw.IdfcCli"), how="inner") \
    .withColumn("ID_CLIENTE", col("nvs.IdfcCli")) \
    .withColumn("DT_INCLUSAO_OPTOUT", col("TsCnct")) \
    .withColumn("DT_SAIDA_OPTOUT", lit(None).cast("string")) \
    .withColumn("CNPJ_GBD", col("nvs.CnpjGstCnct")) \
    .withColumn("TIPO_EVENTO", lit("OPT-OUT"))\
    .select("ID_CLIENTE", "DT_INCLUSAO_OPTOUT", "DT_SAIDA_OPTOUT", "CNPJ_GBD", "TIPO_EVENTO")
# display(df_novos_hist)
# display(df_novos_hist.count()) # 363032

# # CLIENTES QUE FIZERAM REOPT-IN
df_reoptin_hist = df_saida_opt_out.alias("soo") \
    .withColumn("ID_CLIENTE", col("soo.IdfcCli")) \
    .withColumn("DT_INCLUSAO_OPTOUT", lit(None).cast("string")) \
    .withColumn("DT_SAIDA_OPTOUT",
    date_format(from_utc_timestamp(current_timestamp(), "America/Sao_Paulo"), "ddMMyyyy-HHmmss")) \
    .withColumn("CNPJ_GBD", lit(None)) \
    .withColumn("TIPO_EVENTO", lit("REOPT-IN")) \
    .select("ID_CLIENTE", "DT_INCLUSAO_OPTOUT", "DT_SAIDA_OPTOUT", "CNPJ_GBD", "TIPO_EVENTO")
# display(df_reoptin_hist)

# # # PERSISTE O DF PARA REUTILIZAÇÃO NO PROCESSO DE ENVIO PARA O ACPT111 
# # df_reoptin_hist.show()

# UNE OS DOIS DATAFRAMES (NOVOS OPT-OUTS E REOPT-INS)
df_eventos_hist = df_novos_hist.unionByName(df_reoptin_hist)

# display(df_eventos_hist.orderBy(col("TIPO_EVENTO").desc()))
# display(df_eventos_hist.count())

# COMMAND ----------

# GRAVA NA TABELA DE ENVIO DE HISTÓRICO DE CRÉDITO (ACPT111) OS CLIENTES QUE FIZERAM REOPT-IN
window_seq = Window.orderBy("ID_CLIENTE")

df_acpt111_envio = df_reoptin_hist \
    .withColumn("PK_SEQ", row_number().over(window_seq)) \
    .withColumn("DT_HR_CARGA", from_utc_timestamp(current_timestamp(), "America/Sao_Paulo"))

df_acpt111_envio = df_acpt111_envio.select("PK_SEQ", "ID_CLIENTE", "DT_SAIDA_OPTOUT", "DT_HR_CARGA")

df_acpt111_envio.write.mode("overwrite").saveAsTable(f"{LoaderConstants.DEFAULT_CATALOG}.{XMLGeneratorUtility.Parameters.Schemas.SCHEMA.value}.tb_cadpos_acpt103_optout_envio_hist")

# COMMAND ----------

# CAPTURA MUDANÇAS - CLIENTES NOVOS NO OPT-OUT OU CLIENTES QUE ESTAVAM NO OPT-OUT MAS FIZERAM RE-OPT-IN

# CRIA A JANELA PARA OBTER O ÚLTIMO STATUS POR CLIENTE
window_spec = Window.partitionBy("ID_CLIENTE").orderBy(col("PK_SEQ").desc())

# OBTÉM O ÚLTIMO STATUS POR CLIENTE NA TABELA DE HISTÓRICO PARA AVLIAR SE JÁ ESTAVA NO OPT-OUT
df_hist_ult_status = df_hist \
    .withColumn("row_num", row_number().over(window_spec)) \
    .filter(col("row_num") == 1) \
    .drop("row_num")
# display(df_hist_ult_status)

# RELACIONA O EVENTO ANTERIOR NA TABELA DE HISTÓRICO AO NOVO EVENTO POR CLIENTE
df_eventos_com_status = df_eventos_hist.alias("novos") \
    .join(
        df_hist_ult_status.select("ID_CLIENTE", "TIPO_EVENTO").alias("hist"),
        on=col("novos.ID_CLIENTE") == col("hist.ID_CLIENTE"),
        how="left"
    ) \
    .select(
        col("novos.ID_CLIENTE"),
        col("novos.DT_INCLUSAO_OPTOUT"),
        col("novos.DT_SAIDA_OPTOUT"),
        col("novos.CNPJ_GBD"),
        col("novos.TIPO_EVENTO"),
        col("hist.TIPO_EVENTO").alias("TIPO_EVENTO_ANTERIOR")
    )
# display(df_eventos_com_status.orderBy(col("TIPO_EVENTO").desc()))
# display(df_eventos_com_status.count())

df_eventos_novos = df_eventos_com_status.filter(
    (col("TIPO_EVENTO_ANTERIOR").isNull()) |  # CLIENTE NOVO NO HISTÓRICO
    (col("TIPO_EVENTO") != col("TIPO_EVENTO_ANTERIOR"))  # MUDOU DE STATUS
).drop("TIPO_EVENTO_ANTERIOR").withColumn("DT_HR_CARGA",
    from_utc_timestamp(current_timestamp(), "America/Sao_Paulo")
)
df_eventos_novos_cached = df_eventos_novos.cache()

# display(df_eventos_novos_cached)
# display(df_eventos_novos_cached.orderBy(col("TIPO_EVENTO").desc()))
# display(df_eventos_novos_cached.count())

# COMMAND ----------

# GRAVA NA TABELA DE HISTÓRICO, O ÚLTIMO STATUS POR CLIENTE (ENTRARAM NO OPT-OUT OU QUE FIZERAM REOPT-IN)

max_pk_result = df_hist.agg(max("PK_SEQ")).first()
max_pk_current = max_pk_result[0] if max_pk_result[0] is not None else 0
# display(max_pk_current)

window_for_sequence = Window.orderBy("DT_HR_CARGA")

# RECUPERA A TEMP VIEW
# df_eventos_novos_view = spark.table("tmp_vw_eventos_novos")

df_eventos_novos_write_full = (
    df_eventos_novos_cached 
    .withColumn("num_sequencial_lote", row_number().over(window_for_sequence))
    .withColumn("PK_SEQ", (lit(max_pk_current) + col("num_sequencial_lote")).cast(LongType()))
    .drop("num_sequencial_lote")
    )
# display(df_eventos_novos_write)
# display(df_eventos_novos_write.orderBy(col("TIPO_EVENTO").desc()))

df_eventos_novos_write_cleaned = (
    df_eventos_novos_write_full.select(
    "PK_SEQ", 
    "ID_CLIENTE",
    "DT_INCLUSAO_OPTOUT",
    "DT_SAIDA_OPTOUT",
    "CNPJ_GBD",
    "TIPO_EVENTO",
    "DT_HR_CARGA")
    )
# display(df_eventos_novos_write_cleaned.orderBy(col("TIPO_EVENTO").desc()))

# # GRAVA NA TABELA DE HISTÓRICO
df_eventos_novos_write_cleaned.write.mode("append").saveAsTable(f"{LoaderConstants.DEFAULT_CATALOG}.{XMLGeneratorUtility.Parameters.Schemas.SCHEMA.value}.tb_cadpos_acpt103_optout_hist")

# COMMAND ----------

df_hist_atualizada = spark.table(f"{LoaderConstants.DEFAULT_CATALOG}.{XMLGeneratorUtility.Parameters.Schemas.SCHEMA.value}.cadpos_acpt103_optout_hist")

# MAIOR PK_SEQ POR CLIENTE
df_ult_pk = df_hist_atualizada.groupBy("ID_CLIENTE").agg(
    F.max("PK_SEQ").alias("ULT_PK")
)

df_ult_status = (
    df_hist_atualizada.alias("hist")
    .join(
        df_ult_pk.alias("pk"),
        (col("hist.ID_CLIENTE")  == col("pk.ID_CLIENTE"))
        & (col("hist.PK_SEQ")    == col("pk.ULT_PK")),
        how="inner",
    )
    .drop(df_ult_pk.ID_CLIENTE)
    .drop("ULT_PK")
)
# display(df_ult_status.orderBy(col("TIPO_EVENTO").desc()))

# RETORNA APENAS O OPT-OUT VIGENTE
window_seq = Window.orderBy(F.monotonically_increasing_id())
df_optout_vigente = (
    df_ult_status
    .filter(F.col("TIPO_EVENTO") == "OPT-OUT")
    .withColumn("PK_SEQ", F.row_number().over(window_seq))
    .withColumnRenamed("ID_CLIENTE", "IDFCCLI")  # renomeia para bater com a tabela
    .select("PK_SEQ", "IDFCCLI")
)
# GRAVA NA TABELA DE OPT-OUT VIGENTE
# df_optout_vigente.write.mode("overwrite").option("mergeSchema", "true").saveAsTable(f"{LoaderConstants.DEFAULT_CATALOG}.{XMLGeneratorUtility.Parameters.Schemas.SCHEMA.value}.cadpos_opt_out")
# df_optout_vigente.write.mode("overwrite").saveAsTable(nome_tabela_vigente)

df_optout_vigente.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(nome_tabela_vigente)
logger.info(f"Dados do Opt-Out vigente gravados na tabela '{nome_tabela_vigente}'")