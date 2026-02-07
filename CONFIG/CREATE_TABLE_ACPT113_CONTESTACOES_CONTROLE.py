# Databricks notebook source
# MAGIC %md
# MAGIC > **Processo de Geração da tabela de configuração**
# MAGIC
# MAGIC | Camada      | Domínio     | Entidade    |
# MAGIC | ----------  | ----------  | ----------  |
# MAGIC | Serving     | Cadastro Positivo      | cadpos_acpt113_contestacoes_controle     |
# MAGIC
# MAGIC
# MAGIC > *Histórico de Alterações*
# MAGIC
# MAGIC | Time      | Projeto               | Autor                                   | Data               | Descrição                                                              |
# MAGIC |-----------|-----------------------|-----------------------------------------|--------------------|------------------------------------------------------------------------|
# MAGIC | ESS       | Cadastro Positivo     | Daniel Mota|   13/10/2025       | Desenvolvimento inicial do notebook                                    |
# MAGIC
# MAGIC
# MAGIC

# COMMAND ----------

# DBTITLE 1,Importando bibliotecas
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, concat, when, current_timestamp, date_format
from pyspark.sql.types import StructType, StructField, StringType, LongType, TimestampType, IntegerType


# COMMAND ----------

# MAGIC %run ../XML_GENERATOR/UTILITY/xml_generator_utility

# COMMAND ----------

# DBTITLE 1,Carregando o notebook de constantes
# MAGIC %run /Repos/NIE/NIE_DATABRICKS/15-LOADER/LIB/loader_constants

# COMMAND ----------

print(f"{LoaderConstants.DEFAULT_CATALOG}.{XMLGeneratorUtility.Parameters.Schemas.SCHEMA.value}")

# COMMAND ----------

schema = (f"{XMLGeneratorUtility.Parameters.Schemas.SCHEMA.value}")
table_name ="tb_cadpos_acpt113_contestacoes_controle"
target_table = f"{LoaderConstants.DEFAULT_CATALOG}.{schema}.{table_name}"
print(target_table)
# display(spark.sql(f"select * from {target_table} limit 5"))

# COMMAND ----------

schema = StructType([
    StructField("NrUncoCta",    StringType(), True),
    StructField("CnpjGbd",      StringType(), True),
    StructField("TsAclt",       StringType(), True),
    StructField("Cli_IdfcCli",  StringType(), True),
    StructField("TipCta",       StringType(), True),
    StructField("JstCta",       StringType(), True),
    StructField("Opr_NrCtrt",   StringType(), True),
    StructField("Opr_NrFat",    StringType(), True),
    StructField("ObsCta",       StringType(), True),
    StructField("CdOcrCta",     StringType(), True),
    StructField("DT_REC_CTA",   StringType(), True),
    StructField("DT_STATUS",    StringType(), True),
    StructField("DT_RESOLUCAO", StringType(), True),
    StructField("ID_FLUXO",     IntegerType(),True),
    StructField("DT_HR_CARGA",  StringType(), True)
])

# COMMAND ----------

df_contestacoes = spark.createDataFrame([], schema)
df_contestacoes.write.mode("overwrite").saveAsTable(target_table)

# COMMAND ----------

# # CÉLULA COM DADOS DE EXEMPLO, NÃO SERÃO UTILIZADOS EM PRD
# data = [
#     ("0000000000000000000001","11725176000127","12092025-103456","45698392820","O","G04|Fatura|Fatura consta em aberto|08/2025","0000123450000012345600001234500000123406","0000123450000012345600001234500000123456","Cliente tem razao. Sera Corrigido","7",None,None,None,1,"2025-07-04T19:05:14.112Z"),

#     ("0000000000000000000002","03870719000171","21092020-124421","28987187853","O","G03|Fatura|Data de pagamento incorreta|06/2020|23/06/2020","0000123450000012345600001234500000123406","0000123450000012345600001234500000123457",None,None,None,None,None,0,"2025-07-04T14:40:11.656Z"),

#     ("0000000000000000000003","62173620000180","12092020-145244","38503142118","C","CT02|Cliente|Sem relacionamento com a fonte",None,None,"Contestação está em análise","0",None,None,None,1,"2025-07-04T19:05:14.112Z"),

#     ("0000000000000000000004","62173620000180","12092020-145244","22736661877","C","CT02|Cliente|Sem relacionamento com a fonte",None,None,None,None,None,None,None,0,"2025-07-04T14:40:11.656Z"),

#     ("0000000000000000000005","28042871000197","12092020-145244","33946947867","C","CT02|Cliente|Sem relacionamento com a fonte",None,None,None,None,None,None,None,0,"2025-07-04T14:40:11.656Z"),

#     ("0000000000000000000006","29341643000180","10092025-103456","22605157890","O","G04|Fatura|Fatura consta em aberto|08/2025","0000123450000012345600001234500000123406","0000123450000012345600001234500000123456",None,None,None,None,None,0,"2025-07-04T14:40:11.656Z"),

#     ("0000000000000000000007","62173620000180","22072025-142501","22605157890","O","G03|Fatura|Data de pagamento incorreta|06/2025|23/06/2025","0000123450000012345600001234500000123406","0000123450000012345600001234500000123457",None,None,None,None,None,0,"2025-07-04T14:40:11.656Z"),

#     ("0000000000000000000008","11725176000127","12092020-145244","38503142118","C","CT02|Cliente|Sem relacionamento com a fonte",None,None,None,None,None,None,None,0,"2025-07-04T14:40:11.656Z"),

#     ("0000000000000000000009","62173620000180","12092020-145244","22736661877","C","CT02|Cliente|Sem relacionamento com a fonte",None,None,None,None,None,None,None,0,"2025-07-04T14:40:11.656Z"),

#     ("0000000000000000000010","28042871000197","12092020-145244","33946947867","C","CT02|Cliente|Sem relacionamento com a fonte",None,None,None,None,None,None,None,0,"2025-07-04T14:40:11.656Z"),

#     ("0000000000000000000011","29341643000180","20062025-124500","47523748899","C","CT02|Cliente|Sem relacionamento com a fonte",None,None,None,None,None,None,None,0,"2025-07-04T14:40:11.656Z"),

#     ("0000000000000000000012","11725176000127","20062025-124500","47523698890","C","CT02|Cliente|Sem relacionamento com a fonte",None,None,None,None,None,None,None,0,"2025-07-04T14:40:11.656Z"),

#     ("0000000000000000000013","62173620000180","04072025-111222","05546461888","O","G04|Fatura|Fatura consta em aberto|03/2025","0000123450000012345600001234500000123407","0000123450000012345600001234500000123457",None,None,None,None,None,0,"2025-07-04T14:40:11.656Z"),

#     ("0000000000000000000014","28042871000197","04072025-124500","12345678911","C","CT02|Cliente|Sem relacionamento com a fonte",None,None,None,None,None,None,None,0,"2025-07-04T17:48:34.550Z")
# ]

# df_contestacoes = spark.createDataFrame(data, schema)
# # df_contestacoes = spark.createDataFrame([], schema)

# df_contestacoes.write.mode("overwrite").saveAsTable(target_table)
