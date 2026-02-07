# Databricks notebook source
from pyspark.sql import SparkSession
from pyspark.sql import Row

# COMMAND ----------

# MAGIC %run ../CADASTRO_POSITIVO/XML_GENERATOR/UTILITY/xml_generator_utility

# COMMAND ----------

# cpfs_validos = [
#     "98532302408", "603.617.620-11", "688.330.037-60", "169.467.857-11", "833.389.345-72", 
#     "246.247.487-00", "263.484.377-10", "36363547440", "696.387.352-60", "641.126.242-04",
#     "227.366.618-77", "00000000019", "339.469.478-67", "000.000.000-19"
# ]

cpfs_validos = [
    "227.366.618-77",    "33946947867"
]

cpfs_invalidos = [
    "00013033916",    "00001853771",    "00012512185",    "00000199215",    "00000503331",    "00001812101",
    "00003580488",    "00001059569",    "00004630898",    "00000000019",    "00005117713",    "00000422986",
    "00005363180",    "00015181439",    "00028835859",    "00051162600",    "00053554085",    "00075031231",
    "00068261782",    "00085444588",    "00138924076",    "00161200989",    "00188753084",    "00208769523",
    "00238554090",    "00266136783",    "00285594631",    "00306200995",    "00321980694",    "00355782789",
    "00002772610"
]

# cpfs_invalidos = [
#     "12345678910", "99999999999", "00000000000", "22222222222", "33333333333",
#     "44444444444", "55555555555", "66666666666", "77777777777", "88888888888",
#     "abcdefghijk", "123", "1114447773", "529982247251", "aaaaaaaaaaa",
#     "012345", "9999999999a", "111444777350", "!@#$%", "CPFTESTE123",
#     "741852963", "10101010101", "12121212121", "88888888800", "55555555055",
#     "000.000.000-19", "ISSO NÃO É UM CPF"
# ]

linhas = [Row(cpf=c) for c in (cpfs_validos + cpfs_invalidos)]

df_cpf = spark.createDataFrame(linhas)

df_cpf = df_cpf.withColumn("TipCli", lit(1))


# COMMAND ----------

df_validos    = df_cpf.filter(validate_doc(F.col("TipCli"), F.col("cpf")) == True)
df_invalidos  = df_cpf.filter(validate_doc(F.col("TipCli"), F.col("cpf")) == False)

# COMMAND ----------

# display(df_validos)

# COMMAND ----------

# display(df_invalidos)

# COMMAND ----------

# DBTITLE 1,VALIDA O DOCUMENTO DA ÚLTIMA REMESSA DO ACPT111
# MAGIC %sql
# MAGIC SELECT * FROM (
# MAGIC SELECT
# MAGIC     *,
# MAGIC     CASE
# MAGIC         WHEN TipCli = 1 THEN
# MAGIC             -- =========================
# MAGIC             -- VALIDA CPF
# MAGIC             -- =========================
# MAGIC             (
# MAGIC                 length(regexp_replace(IdfcCli, '[^0-9]', '')) = 11
# MAGIC                 AND NOT regexp_replace(IdfcCli, '[^0-9]', '') RLIKE '^(.)\1{10}$'
# MAGIC                 AND
# MAGIC                 (
# MAGIC                     CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''),
# MAGIC                         10, 1
# MAGIC                     ) AS INT)
# MAGIC                     =
# MAGIC                     (
# MAGIC                         (
# MAGIC                             (
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 1, 1) AS INT) * 10 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 2, 1) AS INT) * 9 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 3, 1) AS INT) * 8 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 4, 1) AS INT) * 7 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 5, 1) AS INT) * 6 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 6, 1) AS INT) * 5 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 7, 1) AS INT) * 4 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 8, 1) AS INT) * 3 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 9, 1) AS INT) * 2
# MAGIC                             ) * 10
# MAGIC                         ) % 11
# MAGIC                     ) % 10
# MAGIC                 )
# MAGIC                 AND
# MAGIC                 (
# MAGIC                     CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''),
# MAGIC                         11, 1
# MAGIC                     ) AS INT)
# MAGIC                     =
# MAGIC                     (
# MAGIC                         (
# MAGIC                             (
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 1, 1) AS INT) * 11 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 2, 1) AS INT) * 10 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 3, 1) AS INT) * 9 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 4, 1) AS INT) * 8 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 5, 1) AS INT) * 7 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 6, 1) AS INT) * 6 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 7, 1) AS INT) * 5 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 8, 1) AS INT) * 4 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 9, 1) AS INT) * 3 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 10, 1) AS INT) * 2
# MAGIC                             ) * 10
# MAGIC                         ) % 11
# MAGIC                     ) % 10
# MAGIC                 )
# MAGIC             )
# MAGIC
# MAGIC         WHEN TipCli = 2 THEN
# MAGIC             -- =========================
# MAGIC             -- VALIDA CNPJ
# MAGIC             -- =========================
# MAGIC             (
# MAGIC                 length(regexp_replace(IdfcCli, '[^0-9]', '')) = 14
# MAGIC                 AND NOT regexp_replace(IdfcCli, '[^0-9]', '') RLIKE '^(.)\1{13}$'
# MAGIC                 AND
# MAGIC                 (
# MAGIC                     CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''),
# MAGIC                         13, 1
# MAGIC                     ) AS INT)
# MAGIC                     =
# MAGIC                     (
# MAGIC                         (
# MAGIC                             (
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 1, 1) AS INT) * 5 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 2, 1) AS INT) * 4 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 3, 1) AS INT) * 3 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 4, 1) AS INT) * 2 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 5, 1) AS INT) * 9 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 6, 1) AS INT) * 8 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 7, 1) AS INT) * 7 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 8, 1) AS INT) * 6 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 9, 1) AS INT) * 5 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 10, 1) AS INT) * 4 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 11, 1) AS INT) * 3 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 12, 1) AS INT) * 2
# MAGIC                             ) * 10
# MAGIC                         ) % 11
# MAGIC                     ) % 10
# MAGIC                 )
# MAGIC                 AND
# MAGIC                 (
# MAGIC                     CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''),
# MAGIC                         14, 1
# MAGIC                     ) AS INT)
# MAGIC                     =
# MAGIC                     (
# MAGIC                         (
# MAGIC                             (
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 1, 1) AS INT) * 6 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 2, 1) AS INT) * 5 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 3, 1) AS INT) * 4 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 4, 1) AS INT) * 3 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 5, 1) AS INT) * 2 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 6, 1) AS INT) * 9 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 7, 1) AS INT) * 8 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 8, 1) AS INT) * 7 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 9, 1) AS INT) * 6 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 10, 1) AS INT) * 5 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 11, 1) AS INT) * 4 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 12, 1) AS INT) * 3 +
# MAGIC                                 CAST(substr(regexp_replace(IdfcCli, '[^0-9]', ''), 13, 1) AS INT) * 2
# MAGIC                             ) * 10
# MAGIC                         ) % 11
# MAGIC                     ) % 10
# MAGIC                 )
# MAGIC             )
# MAGIC
# MAGIC         ELSE false
# MAGIC     END AS doc_valido
# MAGIC FROM  nie_dev.sdx_eng_dados.cadpos_acpt111_hist A
# MAGIC  WHERE 1=1
# MAGIC    AND dt_hr_geracao_arquivo = (SELECT max(dt_hr_geracao_arquivo) FROM nie_dev.sdx_eng_dados.cadpos_acpt111_hist)
# MAGIC )
# MAGIC WHERE doc_valido = False
# MAGIC