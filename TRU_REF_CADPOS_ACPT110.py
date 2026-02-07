# Databricks notebook source
# MAGIC %md
# MAGIC > *Processo de Geração do Arquivo ACPT110 - Retorno de Configuração*
# MAGIC
# MAGIC | Camada      | Domínio     | Entidade    |
# MAGIC | ----------  | ----------  | ----------  |
# MAGIC | Serving     | CADPOS      | ACPT110     |
# MAGIC
# MAGIC
# MAGIC > *Histórico de Alterações*
# MAGIC
# MAGIC | Time      | Projeto               | Autor                                   | Data               | Descrição                                                              |
# MAGIC |-----------|-----------------------|-----------------------------------------|--------------------|------------------------------------------------------------------------|
# MAGIC | ESS       | Cadastro Positivo     | Daniel Mota Lopes                       |   02/07/2025       | Desenvolvimento inicial do notebook                                    |
# MAGIC | ESS       | Cadastro Positivo     | xxxxxxxxxxxxxxxxx                       |   xx/xx/xxxx       | xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx                                     |
# MAGIC
# MAGIC ## 📄 Descrição do Arquivo ACPT110
# MAGIC
# MAGIC ### O que é?
# MAGIC
# MAGIC O ACPT110 é um arquivo de retorno gerado no D+1 pelos Gestores de Bancos de Dados (GBDs) para as Fontes (Distribuidoras de Gás Natural).
# MAGIC
# MAGIC ### Finalidade
# MAGIC
# MAGIC - Informar se o ACPT109 (Configuração da Fonte) foi processado com sucesso.
# MAGIC - Reportar eventuais erros no processamento.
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
    sg_file_prefix="ACPT110",
    list_explode=[""],
    root_node="RtnCfg"
)

# COMMAND ----------

# DBTITLE 1,Tabelas Utilizadas
# TABELAS UTILIZADAS
df_acpt110_raw        = spark.table(f"{LoaderConstants.DEFAULT_CATALOG}.shared.cadpos_acpt110_raw")
df_ocorrencias        = spark.table(f"{LoaderConstants.DEFAULT_CATALOG}.{XMLGeneratorUtility.Parameters.Schemas.SCHEMA.value}.cadpos_codigos_ocorrencias")

# COMMAND ----------

# DBTITLE 1,Grava o conteúdo na tabela
# target_table_name = "nie_dev.shared.cadpos_acpt110_parseado"

# DEFINE OS SCHEMAS POSSÍVEIS COM BASE NO ACPT110
ppl_struct_schema = StructType([
    StructField("CdOcrPpl", LongType(), True),
    StructField("CttPpl", ArrayType(StructType([
        StructField("NmCttPpl", StringType(), True),
        StructField("CdOcrCttPpl", LongType(), True)
    ])), True),
    StructField("AtdtCsmoPpl", ArrayType(StructType([
        StructField("DptAtdtCsmoPpl", StringType(), True),
        StructField("CdOcrAtdtCsmoPpl", LongType(), True)
    ])), True),
    StructField("AutdLmnrPpl", ArrayType(StructType([
        StructField("CpfAutdLmnrPpl", LongType(), True),
        StructField("CdOcrAutdLmnrPpl", LongType(), True)
    ])), True)
])

prtc_array_schema = ArrayType(StructType([
    StructField("CnpjPct", LongType(), True),
    StructField("CdOcrPct", LongType(), True),
    StructField("CttPct", ArrayType(StructType([
        StructField("NmCttPct", StringType(), True),
        StructField("CdOcrCttPct", LongType(), True)
    ])), True),
    StructField("AtdtCsmoPct", ArrayType(StructType([
        StructField("DptAtdtCsmoPct", StringType(), True),
        StructField("CdOcrAtdtCsmoPct", LongType(), True)
    ])), True),
    StructField("AutdLmnrPct", ArrayType(StructType([
        StructField("CpfAutdLmnrPct", LongType(), True),
        StructField("CdOcrAutdLmnrPct", LongType(), True)
    ])), True)
]))

# PREPARA A TAG PPL E APLICA LÓGICA, CASO COLUNAS NÃO EXISTAM
select_cols_for_parsed = [col_name for col_name in df_acpt110_raw.columns]
if "Ppl" not in select_cols_for_parsed:
    select_cols_for_parsed.append(lit(None).cast(StringType()).alias("Ppl"))
if "Prtc" not in select_cols_for_parsed:
    select_cols_for_parsed.append(lit(None).cast(StringType()).alias("Prtc"))

df_parsed = df_acpt110_raw.select(*select_cols_for_parsed).select(
    "*", # Inclui todas as colunas existentes
    from_json(col("Ppl"), ppl_struct_schema).alias("parsed_ppl_struct"),
    from_json(col("Prtc"), prtc_array_schema).alias("parsed_prtc_array")
)

df_final_flattened = df_parsed.select(
    col("CnpjGbd"), col("CnpjIf"), col("NrRms"), col("SeqlRms"), col("DtRms"), col("CdOcr"),
    
    # PPL
    col("parsed_ppl_struct.CdOcrPpl").alias("Ppl_CdOcrPpl"),
    
    # CTTPPL
    col("parsed_ppl_struct.CttPpl").getItem(0).getField("NmCttPpl").alias("Ppl_CttPpl_NmCttPpl"),
    col("parsed_ppl_struct.CttPpl").getItem(0).getField("CdOcrCttPpl").alias("Ppl_CttPpl_CdOcrCttPpl"),
    
    # ATDTCSMOPPL 
    col("parsed_ppl_struct.AtdtCsmoPpl").getItem(0).getField("DptAtdtCsmoPpl").alias("Ppl_AtdtCsmoPpl_DptAtdtCsmoPpl"),
    col("parsed_ppl_struct.AtdtCsmoPpl").getItem(0).getField("CdOcrAtdtCsmoPpl").alias("Ppl_AtdtCsmoPpl_CdOcrAtdtCsmoPpl"),
    
    # ATDTLMNRPPL
    col("parsed_ppl_struct.AutdLmnrPpl").getItem(0).getField("CpfAutdLmnrPpl").alias("Ppl_AutdLmnrPpl_CpfAutdLmnrPpl"),
    col("parsed_ppl_struct.AutdLmnrPpl").getItem(0).getField("CdOcrAutdLmnrPpl").alias("Ppl_AutdLmnrPpl_CdOcrAutdLmnrPpl"),
    
    # PRTC
    col("parsed_prtc_array").getItem(0).getField("CnpjPct").alias("Prtc_CnpjPct"),
    col("parsed_prtc_array").getItem(0).getField("CdOcrPct").alias("Prtc_CdOcrPct"),

    # CTTPCT
    col("parsed_prtc_array").getItem(0).getField("CttPct").getItem(0).getField("NmCttPct").alias("Prtc_CttPct_NmCttPct"),
    col("parsed_prtc_array").getItem(0).getField("CttPct").getItem(0).getField("CdOcrCttPct").alias("Prtc_CttPct_CdOcrCttPct"),

    # ATDTCSMOPCT 
    col("parsed_prtc_array").getItem(0).getField("AtdtCsmoPct").getItem(0).getField("DptAtdtCsmoPct").alias("Prtc_AtdtCsmoPct_DptAtdtCsmoPct"),
    col("parsed_prtc_array").getItem(0).getField("AtdtCsmoPct").getItem(0).getField("CdOcrAtdtCsmoPct").alias("Prtc_AtdtCsmoPct_CdOcrAtdtCsmoPct"),

    # ATDTLMNRPCT
    col("parsed_prtc_array").getItem(0).getField("AutdLmnrPct").getItem(0).getField("CpfAutdLmnrPct").alias("Prtc_AutdLmnrPct_CpfAutdLmnrPct"),
    col("parsed_prtc_array").getItem(0).getField("AutdLmnrPct").getItem(0).getField("CdOcrAutdLmnrPct").alias("Prtc_AutdLmnrPct_CdOcrAutdLmnrPct"),

    # COLUNAS DE CONTROLE
    col("dt_processamento"), col("dt_arquivo"), col("nm_arquivo"), col("arquivo_processado"), col("tipo_elemento")
)

# print(f"Dropando a tabela existente '{target_table_name}' (se existir)...")
# spark.sql(f"DROP TABLE IF EXISTS {LoaderConstants.DEFAULT_CATALOG}.shared.cadpos_acpt110_parseado")
spark.sql(f"TRUNCATE TABLE {LoaderConstants.DEFAULT_CATALOG}.shared.cadpos_acpt110_parseado")

# print(f"Criando e salvando o DataFrame achatado em '{target_table_name}'...")
df_final_flattened.write \
    .mode("overwrite") \
    .format("delta") \
    .option("overwriteSchema", "true") \
    .saveAsTable("nie_dev.shared.cadpos_acpt110_parseado")

# print(f"Tabela '{target_table_name}' criada/atualizada com sucesso!")

# COMMAND ----------

# DBTITLE 1,Cria o 'De-Para' por coluna da Tabela
de_para_colunas_data = [
    ("CnpjGbd",                           "CNPJ do GBD"),
    ("CnpjIf",                            "CNPJ da Instituição Financeira"),
    ("NrRms",                             "Número de Remessa"),
    ("SeqlRms",                           "Sequencial da Remessa"),
    ("DtRms",                             "Data da Remessa"),
    ("CdOcr",                             "Código de Ocorrência do Arquivo"),
    ("Ppl_CdOcrPpl",                      "Código de Ocorrência Principal"),
    ("Ppl_CttPpl_NmCttPpl",               "Nome do Contato Principal"),
    ("Ppl_CttPpl_CdOcrCttPpl",            "Código de Ocorrência do Contato Principal"),
    ("Ppl_AtdtCsmoPpl_DptAtdtCsmoPpl",    "Departamento de Atendimento ao Consumidor Principal"),
    ("Ppl_AtdtCsmoPpl_CdOcrAtdtCsmoPpl",  "Código de Ocorrência do Atendimento ao Consumidor Principal"),
    ("Ppl_AutdLmnrPpl_CpfAutdLmnrPpl",    "CPF Autorizado Liminar Principal"),
    ("Ppl_AutdLmnrPpl_CdOcrAutdLmnrPpl",  "Código de Ocorrência Autorizado Liminar Principal"),
    ("Prtc_CnpjPct",                      "CNPJ do Participante"),
    ("Prtc_CdOcrPct",                     "Código de Ocorrência do Participante"),
    ("Prtc_CttPct_NmCttPct",              "Nome do Contato do Participante"),
    ("Prtc_CttPct_CdOcrCttPct",           "Código de Ocorrência do Contato do Participante"),
    ("Prtc_AtdtCsmoPct_DptAtdtCsmoPct",   "Departamento de Atendimento ao Consumidor do Participante"),
    ("Prtc_AtdtCsmoPct_CdOcrAtdtCsmoPct", "Código de Ocorrência do Atendimento ao Consumidor do Participante"),
    ("Prtc_AutdLmnrPct_CpfAutdLmnrPct",   "CPF Autorizado Liminar do Participante"),
    ("Prtc_AutdLmnrPct_CdOcrAutdLmnrPct", "Código de Ocorrência Autorizado Liminar do Participante")
]

schema_de_para = StructType([
    StructField("nome_reduzido", StringType(), False),
    StructField("descricao_campo", StringType(), False)
])

df_de_para_colunas = spark.createDataFrame(de_para_colunas_data, schema_de_para)

# COMMAND ----------

# display(df_de_para_colunas)

# COMMAND ----------

tabela_final_controle = f"{LoaderConstants.DEFAULT_CATALOG}.shared.cadpos_acpt110_com_descricoes" 

df_ocorrencias_join = df_ocorrencias.select(
    col("cd_ocorrencia"), 
    col("ds_ocorrencia") 
)

colunas_codigo_ocorrencia = [
    ("CdOcr", "desc_CdOcr"), 
    ("Ppl_CdOcrPpl", "desc_Ppl_CdOcrPpl"), 
    ("Prtc_CdOcrPct", "desc_Prtc_CdOcrPct"), 
    ("Ppl_CttPpl_CdOcrCttPpl", "desc_Ppl_CttPpl_CdOcrCttPpl"), 
    ("Ppl_AtdtCsmoPpl_CdOcrAtdtCsmoPpl", "desc_Ppl_AtdtCsmoPpl_CdOcrAtdtCsmoPpl"), 
    ("Ppl_AutdLmnrPpl_CdOcrAutdLmnrPpl", "desc_Ppl_AutdLmnrPpl_CdOcrAutdLmnrPpl"), 
    ("Prtc_CttPct_CdOcrCttPct", "desc_Prtc_CttPct_CdOcrCttPct"), 
    ("Prtc_AtdtCsmoPct_CdOcrAtdtCsmoPct", "desc_Prtc_AtdtCsmoPct_CdOcrAtdtCsmoPct"), 
    ("Prtc_AutdLmnrPct_CdOcrAutdLmnrPct", "desc_Prtc_AutdLmnrPct_CdOcrAutdLmnrPct")
]

df_com_descricoes = df_final_flattened

for col_codigo, col_descricao_alias in colunas_codigo_ocorrencia:
    ocorrencias_alias = f"ocor_{col_codigo.replace('.', '_')}" 
    
    df_com_descricoes = df_com_descricoes.join(
        df_ocorrencias_join.alias(ocorrencias_alias), # Use o df_ocorrencias_para_join
        on=col(col_codigo) == col(f"{ocorrencias_alias}.cd_ocorrencia"), 
        how="left_outer"
    ).select(
        df_com_descricoes["*"], 
        col(f"{ocorrencias_alias}.ds_ocorrencia").alias(col_descricao_alias) # <--- ACESSE ds_ocorrencia E DÊ O ALIAS FINAL
    )

display(df_com_descricoes)


# # --- Salvar o DataFrame Resultante na Nova Tabela Delta ---
# # print(f"Salvando o DataFrame com descrições de ocorrência em '{tabela_final_controle}'...")

# # Opcional: Dropar a tabela se ela já existir para garantir um esquema limpo
# # spark.sql(f"DROP TABLE IF EXISTS {tabela_final_controle}")

# display(df_com_descricoes)

# # Descomente as linhas abaixo para salvar a tabela Delta
# # df_com_descricoes.write \
# #    .mode("overwrite") \
# #    .format("delta") \
# #    .option("overwriteSchema", "true") \
# #    .saveAsTable(tabela_final_controle)

# # print(f"Tabela '{tabela_final_controle}' criada/atualizada com sucesso!")

# COMMAND ----------

# display(df_com_descricoes)

df_com_descricoes_msgs = df_com_descricoes.withColumn("msg", concat_ws(f"Erro no Campo: ", col("Ppl_CttPpl_CdOcrCttPpl"), col("desc_Ppl_CttPpl_CdOcrCttPpl")))
df_com_descricoes_msgs = df_com_descricoes_msgs.select("msg")
display(df_com_descricoes_msgs)
