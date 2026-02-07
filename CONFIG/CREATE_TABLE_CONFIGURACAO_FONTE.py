# Databricks notebook source
# MAGIC %md
# MAGIC > **Processo de Geração da tabela de configuração**
# MAGIC
# MAGIC | Camada      | Domínio     | Entidade    |
# MAGIC | ----------  | ----------  | ----------  |
# MAGIC | Serving     | Configuração      | cadpos_configuracao_fonte     |
# MAGIC
# MAGIC
# MAGIC > *Histórico de Alterações*
# MAGIC
# MAGIC | Time      | Projeto               | Autor                                   | Data               | Descrição                                                              |
# MAGIC |-----------|-----------------------|-----------------------------------------|--------------------|------------------------------------------------------------------------|
# MAGIC | ESS       | Cadastro Positivo     | Daniel Mota Lopes|   13/08/2025       | Desenvolvimento inicial do notebook                                    |
# MAGIC
# MAGIC
# MAGIC

# COMMAND ----------

# DBTITLE 1,Importando bibliotecas
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import col, lit, concat, when, current_timestamp, date_format, current_date, date_format
from pyspark.sql.types import StructType, StructField, StringType, LongType, TimestampType


# COMMAND ----------

# DBTITLE 1,Inicia a sessão do spark
spark = SparkSession.getActiveSession()

if not spark:
    spark = SparkSession.builder.appName("ConfigCadPos").getOrCreate()
else:
    print("Sessão Spark existente foi reutilizada.")


# COMMAND ----------

# DBTITLE 1,Carregando o notebook de constantes
# MAGIC %run /Repos/NIE/NIE_DATABRICKS/15-LOADER/LIB/loader_constants

# COMMAND ----------

# DBTITLE 1,Define o Schema e Tabela
schema = "sdx_eng_dados"
table_name ="cadpos_configuracao_fonte"
target_table = f"{LoaderConstants.DEFAULT_CATALOG}.{schema}.{table_name}"
print(f" TABELA A SER CRIADA: '{target_table}'")

# COMMAND ----------

# DBTITLE 1,CNPJs DOS GBDs
cnpjs_gestor_bd = [
    "03870719000171",
    "11725176000127",
    "28042871000197",
    "62173620000180",
    "29341643000180"
]

# COMMAND ----------

base_data = {
    "CD_CNPJ_FONTE":                                    "61856571000117",
    "NR_REMESSA":                                       "000000001",
    "NR_SEQUENCIAL_REMESSA":                            "001",
    "DT_REMESSA":                                       "2025-04-16",
    "NM_PRINCIPAL":                                     "Companhia de Gás de São Paulo - Comgás",
    "CD_CNPJ_PRINCIPAL":                                "61856571000117",
    "DS_SITE_PRINCIPAL":                                "https://www.comgas.com.br/",
    "DS_LOGRADOURO_PRINCIPAL":                          "Avenida Brigadeiro Faria Lima, n. 3732, 27 andar",
    "DS_COMPLEMENTO_ENDERECO_PRINCIPAL":                "Sala 01",
    "NM_BAIRRO_PRINCIPAL":                              "Itaim Bibi",
    "CD_CEP_PRINCIPAL":                                 "04538132",
    "NM_MUNICIPIO_PRINCIPAL":                           "São Paulo",
    "SG_UF_PRINCIPAL":                                  "SP",
    "NM_CONTATO_PRINCIPAL":                             "Aluane Santana Silva",
    "NM_DEPARTAMENTO_CONTATO_PRINCIPAL":                "Arrecadação e Cobrança",
    "NM_CARGO_CONTATO_PRINCIPAL":                       "Coordenadora Crédito e Cobrança",
    "NR_DDD_TELEFONE_CONTATO_PRINCIPAL":                "11",
    "NR_TELEFONE_CONTATO_PRINCIPAL":                    "996810126",
    "NR_RAMAL_TELEFONE_CONTATO_PRINCIPAL":              "n/a",
    "DS_EMAIL_CONTATO_PRINCIPAL":                       "alssilva@comgas.com.br",
    "NM_DEPART_ATEND_CONS_PRINCIPAL":                   "Central de Relacionamento",
    "TP_TELEFONE_ATEND_CONS_PRINCIPAL":                 "DEMAIS REGIOES",
    "CD_PAIS_TELEFONE_ATEND_CONS_PRINCIPAL":            "55",
    "NR_DDD_TELEFONE_ATEND_CONS_PRINCIPAL":             "11",
    "NR_TELEFONE_ATEND_CONS_PRINCIPAL":                 "08000110197",
    "DS_EMAIL_ATEND_CONS_PRINCIPAL":                    "consumidor@comgas.com.br",
    "NM_AUTORIZADO_LIMINAR_PRINCIPAL":                  "Patricia Fernanda Garcia",
    "CD_CPF_AUTORIZADO_LIMINAR_PRINCIPAL":              "40253063876",
    "NR_DDD_TELEFONE_AUTORIZADO_LIMINAR_PRINCIPAL":     "19",
    "NR_TELEFONE_AUTORIZADO_LIMINAR_PRINCIPAL":         "993388032",
    "NR_RAMAL_TELEFONE_AUTORIZADO_LIMINAR_PRINCIPAL":   "n/a",
    "DS_EMAIL_AUTORIZADO_LIMINAR_PRINCIPAL":            "pgarcia@comgas.com.br"
}

# COMMAND ----------

data = []
for idx, cnpj_gestor in enumerate(cnpjs_gestor_bd, start=1):
    registro = {
        "ID_CFG_FONTE": idx,
        "CD_CNPJ_FONTE": base_data["CD_CNPJ_FONTE"],
        "CD_CNPJ_GESTOR_BD": cnpj_gestor,
        "NR_REMESSA": base_data["NR_REMESSA"],
        "NR_SEQUENCIAL_REMESSA": base_data["NR_SEQUENCIAL_REMESSA"],
        "DT_REMESSA": base_data["DT_REMESSA"],
        "NM_PRINCIPAL": base_data["NM_PRINCIPAL"],
        "CD_CNPJ_PRINCIPAL": base_data["CD_CNPJ_PRINCIPAL"],
        "DS_SITE_PRINCIPAL": base_data["DS_SITE_PRINCIPAL"],
        "DS_LOGRADOURO_PRINCIPAL": base_data["DS_LOGRADOURO_PRINCIPAL"],
        "DS_COMPLEMENTO_ENDERECO_PRINCIPAL": base_data["DS_COMPLEMENTO_ENDERECO_PRINCIPAL"],
        "NM_BAIRRO_PRINCIPAL": base_data["NM_BAIRRO_PRINCIPAL"],
        "CD_CEP_PRINCIPAL": base_data["CD_CEP_PRINCIPAL"],
        "NM_MUNICIPIO_PRINCIPAL": base_data["NM_MUNICIPIO_PRINCIPAL"],
        "SG_UF_PRINCIPAL": base_data["SG_UF_PRINCIPAL"],
        "NM_CONTATO_PRINCIPAL": base_data["NM_CONTATO_PRINCIPAL"],
        "NM_DEPARTAMENTO_CONTATO_PRINCIPAL": base_data["NM_DEPARTAMENTO_CONTATO_PRINCIPAL"],
        "NM_CARGO_CONTATO_PRINCIPAL": base_data["NM_CARGO_CONTATO_PRINCIPAL"],
        "NR_DDD_TELEFONE_CONTATO_PRINCIPAL": base_data["NR_DDD_TELEFONE_CONTATO_PRINCIPAL"],
        "NR_TELEFONE_CONTATO_PRINCIPAL": base_data["NR_TELEFONE_CONTATO_PRINCIPAL"],
        "NR_RAMAL_TELEFONE_CONTATO_PRINCIPAL": base_data["NR_RAMAL_TELEFONE_CONTATO_PRINCIPAL"],
        "DS_EMAIL_CONTATO_PRINCIPAL": base_data["DS_EMAIL_CONTATO_PRINCIPAL"],
        "NM_DEPART_ATEND_CONS_PRINCIPAL": base_data["NM_DEPART_ATEND_CONS_PRINCIPAL"],
        "TP_TELEFONE_ATEND_CONS_PRINCIPAL": base_data["TP_TELEFONE_ATEND_CONS_PRINCIPAL"],
        "CD_PAIS_TELEFONE_ATEND_CONS_PRINCIPAL": base_data["CD_PAIS_TELEFONE_ATEND_CONS_PRINCIPAL"],
        "NR_DDD_TELEFONE_ATEND_CONS_PRINCIPAL": base_data["NR_DDD_TELEFONE_ATEND_CONS_PRINCIPAL"],
        "NR_TELEFONE_ATEND_CONS_PRINCIPAL": base_data["NR_TELEFONE_ATEND_CONS_PRINCIPAL"],
        "DS_EMAIL_ATEND_CONS_PRINCIPAL": base_data["DS_EMAIL_ATEND_CONS_PRINCIPAL"],
        "NM_AUTORIZADO_LIMINAR_PRINCIPAL": base_data["NM_AUTORIZADO_LIMINAR_PRINCIPAL"],
        "CD_CPF_AUTORIZADO_LIMINAR_PRINCIPAL": base_data["CD_CPF_AUTORIZADO_LIMINAR_PRINCIPAL"],
        "NR_DDD_TELEFONE_AUTORIZADO_LIMINAR_PRINCIPAL": base_data["NR_DDD_TELEFONE_AUTORIZADO_LIMINAR_PRINCIPAL"],
        "NR_TELEFONE_AUTORIZADO_LIMINAR_PRINCIPAL": base_data["NR_TELEFONE_AUTORIZADO_LIMINAR_PRINCIPAL"],
        "NR_RAMAL_TELEFONE_AUTORIZADO_LIMINAR_PRINCIPAL": base_data["NR_RAMAL_TELEFONE_AUTORIZADO_LIMINAR_PRINCIPAL"],
        "DS_EMAIL_AUTORIZADO_LIMINAR_PRINCIPAL": base_data["DS_EMAIL_AUTORIZADO_LIMINAR_PRINCIPAL"]
    }
    data.append(registro)

df_109_data = spark.createDataFrame(data)

ordered_cols = [
    "ID_CFG_FONTE",
    "CD_CNPJ_FONTE",
    "CD_CNPJ_GESTOR_BD",
    "NR_REMESSA",
    "NR_SEQUENCIAL_REMESSA",
    "DT_REMESSA",
    "NM_PRINCIPAL",
    "CD_CNPJ_PRINCIPAL",
    "DS_SITE_PRINCIPAL",
    "DS_LOGRADOURO_PRINCIPAL",
    "DS_COMPLEMENTO_ENDERECO_PRINCIPAL",
    "NM_BAIRRO_PRINCIPAL",
    "CD_CEP_PRINCIPAL",
    "NM_MUNICIPIO_PRINCIPAL",
    "SG_UF_PRINCIPAL",
    "NM_CONTATO_PRINCIPAL",
    "NM_DEPARTAMENTO_CONTATO_PRINCIPAL",
    "NM_CARGO_CONTATO_PRINCIPAL",
    "NR_DDD_TELEFONE_CONTATO_PRINCIPAL",
    "NR_TELEFONE_CONTATO_PRINCIPAL",
    "NR_RAMAL_TELEFONE_CONTATO_PRINCIPAL",
    "DS_EMAIL_CONTATO_PRINCIPAL",
    "NM_DEPART_ATEND_CONS_PRINCIPAL",
    "TP_TELEFONE_ATEND_CONS_PRINCIPAL",
    "CD_PAIS_TELEFONE_ATEND_CONS_PRINCIPAL",
    "NR_DDD_TELEFONE_ATEND_CONS_PRINCIPAL",
    "NR_TELEFONE_ATEND_CONS_PRINCIPAL",
    "DS_EMAIL_ATEND_CONS_PRINCIPAL",
    "NM_AUTORIZADO_LIMINAR_PRINCIPAL",
    "CD_CPF_AUTORIZADO_LIMINAR_PRINCIPAL",
    "NR_DDD_TELEFONE_AUTORIZADO_LIMINAR_PRINCIPAL",
    "NR_TELEFONE_AUTORIZADO_LIMINAR_PRINCIPAL",
    "NR_RAMAL_TELEFONE_AUTORIZADO_LIMINAR_PRINCIPAL",
    "DS_EMAIL_AUTORIZADO_LIMINAR_PRINCIPAL"
]
df_109_data = df_109_data.select(ordered_cols).withColumn("DT_HR_CARGA", date_format(current_timestamp(), "yyyy-MM-dd HH:mm:ss"))

# COMMAND ----------

# DBTITLE 1,Persistindo dados
spark.sql(f"DROP TABLE IF EXISTS target_table")

df_109_data.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(target_table)

# COMMAND ----------

# DBTITLE 1,Adicionando comentário na tabela
comentario = "Contém as informações cadastrais e de contato da Comgás para o Cadastro Positivo, utilizadas na configuração do ACPT109."

command = f"COMMENT ON TABLE {target_table} IS '{comentario}'"
spark.sql(command)