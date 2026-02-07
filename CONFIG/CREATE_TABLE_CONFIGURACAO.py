# Databricks notebook source
# MAGIC %md
# MAGIC > **Processo de Geração da tabela de configuração**
# MAGIC
# MAGIC | Camada      | Domínio     | Entidade    |
# MAGIC | ----------  | ----------  | ----------  |
# MAGIC | Serving     | Configuração      | cadpos_parametros_configuracao     |
# MAGIC
# MAGIC
# MAGIC > *Histórico de Alterações*
# MAGIC
# MAGIC | Time      | Projeto               | Autor                                   | Data               | Descrição                                                              |
# MAGIC |-----------|-----------------------|-----------------------------------------|--------------------|------------------------------------------------------------------------|
# MAGIC | ESS       | Cadastro Positivo     | Rodrigo Luiz Soares|   13/08/2025       | Desenvolvimento inicial do notebook                                    |
# MAGIC
# MAGIC
# MAGIC ## 📄 Descrição do processo
# MAGIC
# MAGIC O notebook **gera os parâmetros de configuração operacionais** do sistema, como chaves de criptografia e caminhos de diretórios. Em seguida, ele **estrutura os dados gerados** e os insere na tabela `nie_dev.sdx_eng_dados.cadpos_parametros_configuracao_crypto`. Isso cria um **repositório centralizado e persistente** com todos os parâmetros de configuração do projeto.
# MAGIC
# MAGIC ### Tabela `cadpos_parametros_configuracao_crypto` 
# MAGIC armazena parâmetros de configuração relacionados à criptografia, diretórios de entrada/saída e limites de processamento para arquivos do Cadastro Positivo, permitindo o controle e a automação dos fluxos de dados entre sistemas e parceiros.
# MAGIC
# MAGIC A tabela abaixo, descreve os parâmetros de configuração utilizados no projeto. Eles são essenciais para o correto funcionamento das operações de processamento de arquivos.
# MAGIC
# MAGIC | Parâmetro | Tipo | Descrição |
# MAGIC | :--- | :--- | :--- |
# MAGIC | `NR_CNPJ_TARGET_FILE_PREFIX` | `string` | **CNPJ do Prefixo do Arquivo Alvo.** Identifica a empresa de destino do arquivo. |
# MAGIC | `NM_GBD` | `string` | **Nome do Gestor de Banco de Dados (Bureaux).** Nome da entidade responsável pela gestão dos dados. |
# MAGIC | `SG_FILE_PREFIX` | `string` | **Sigla/Prefixo do Arquivo.** Sigla utilizada para a padronização dos nomes de arquivos. |
# MAGIC | `QT_MAX_ZIP_SIZE_MB` | `double` | **Tamanho Máximo do ZIP (MB).** Limite de tamanho em megabytes para os arquivos compactados. |
# MAGIC | `QT_MAX_ROWS` | `int` | **Quantidade Máxima de Linhas.** Limite de linhas por arquivo a ser processado. |
# MAGIC | `NR_CNPJ_SOURCE_FILE_PREFIX` | `string` | **CNPJ do Prefixo do Arquivo de Origem.** Identifica a empresa de origem do arquivo. |
# MAGIC | `DS_CRYPTO_PUB_KEY_FROM_GBD` | `string` | **Chave Pública de Criptografia do GBD.** Chave recebida para decriptografia de arquivos. |
# MAGIC | `DS_CRYPTO_PUB_KEY_FOR_GBD` | `string` | **Chave Pública de Criptografia para o GBD.** Chave utilizada para criptografar arquivos enviados. |
# MAGIC | `DS_CRYPTO_PVT_KEY_FOR_GBD` | `string` | **Chave Privada de Criptografia para o GBD.** Chave privada para assinatura ou decriptografia. |
# MAGIC | `DS_CRYPTO_PWD_PVT_KEY_FOR_GBD` | `string` | **Senha da Chave Privada.** Senha para acessar a chave privada de criptografia. |
# MAGIC | `DS_XSD_PATH` | `string` | **Caminho do Arquivo XSD.** Localização do schema de validação dos arquivos XML. |
# MAGIC | `DS_JSON_ERROR_DIR` | `string` | **Diretório de Erros JSON.** Local onde são armazenados os arquivos de erro em formato JSON. |
# MAGIC | `DS_OUTPUT_DIR` | `string` | **Diretório de Saída.** Local de destino dos arquivos processados com sucesso. |
# MAGIC | `DS_ERROR_DIR` | `string` | **Diretório de Erros.** Local de destino para arquivos que falharam no processamento. |
# MAGIC | `DS_PGP_INPUT_LONG_DIR` | `string` | **Diretório de Entrada PGP.** Diretório de entrada PGP (caminho longo). |
# MAGIC | `DS_PGP_INPUT_SHORT_DIR` | `string` | **Diretório de Entrada PGP.** Diretório de entrada PGP (caminho curto). |
# MAGIC | `DS_PGP_OUTPUT_LONG_DIR` | `string` | **Diretório de Saída PGP.** Diretório de saída PGP (caminho longo). |
# MAGIC | `DS_PGP_OUTPUT_SHORT_DIR` | `string` | **Diretório de Saída PGP.** Diretório de saída PGP (caminho curto). |
# MAGIC | `DS_XML_OUTPUT_LONG_DIR` | `string` | **Diretório de Saída XML.** Diretório de saída XML (caminho longo). |
# MAGIC | `DS_XML_OUTPUT_SHORT_DIR` | `string` | **Diretório de Saída XML.** Diretório de saída XML (caminho curto). |
# MAGIC | `DS_XML_INPUT_LONG_DIR` | `string` | **Diretório de Entrada XML.** Diretório de entrada XML (caminho longo). |
# MAGIC | `DS_XML_INPUT_SHORT_DIR` | `string` | **Diretório de Entrada XML.** Diretório de entrada XML (caminho curto). |
# MAGIC | `DS_ZIP_OUTPUT_LONG_DIR` | `string` | **Diretório de Saída ZIP.** Diretório de saída ZIP (caminho longo). |
# MAGIC | `DS_ZIP_OUTPUT_SHORT_DIR` | `string` | **Diretório de Saída ZIP.** Diretório de saída ZIP (caminho curto). |
# MAGIC | `DS_ZIP_INPUT_LONG_DIR` | `string` | **Diretório de Entrada ZIP.** Diretório de entrada ZIP (caminho longo). |
# MAGIC | `DS_ZIP_INPUT_SHORT_DIR` | `string` | **Diretório de Entrada ZIP.** Diretório de entrada ZIP (caminho curto). |
# MAGIC | `DS_PGP_OUTPUT_LONG_DIR_ADF` | `string` | **Diretório de Saída PGP.** Diretório de saída dos arquivos PGP utilizado pelo ADF (caminho curto). |
# MAGIC | `DS_PGP_INTPUT_LONG_DIR_ADF` | `string` | **Diretório de Saída PGP.** Diretório de entrada dos arquivos PGP utilizado pelo ADF (caminho curto). |
# MAGIC
# MAGIC
# MAGIC

# COMMAND ----------

# DBTITLE 1,Importando bibliotecas
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import col, lit, concat, when, current_timestamp, date_format
from pyspark.sql.types import StructType, StructField, StringType, LongType, TimestampType


# COMMAND ----------

# DBTITLE 1,Inicia a sessão do spark
spark = SparkSession.getActiveSession()

if not spark:
    spark = SparkSession.builder.appName("ConfigCadPos").getOrCreate()
else:
    print("Sessão Spark existente foi reutilizada.")

# COMMAND ----------

# MAGIC %run ../XML_GENERATOR/UTILITY/xml_generator_utility

# COMMAND ----------

# DBTITLE 1,Carregando o notebook de constantes
# MAGIC %run /Repos/NIE/NIE_DATABRICKS/15-LOADER/LIB/loader_constants

# COMMAND ----------

# DBTITLE 1,Carregando variáveis
schema = (f"{XMLGeneratorUtility.Parameters.Schemas.SCHEMA.value}")
table_name ="tb_cadpos_parametros_configuracao"
target_table = f"{LoaderConstants.DEFAULT_CATALOG}.{schema}.{table_name}"

base_dir = f"/Volumes/{LoaderConstants.DEFAULT_CATALOG}/shared/vl_cadastro_positivo/pyxmlgenerator"
base_dir_adf= f"/Volumes/{LoaderConstants.DEFAULT_CATALOG}/default/non_sensitive_staging/cadastro_positivo"
dir_schema = f"{base_dir}/config/schemas/"

# COMMAND ----------

# DBTITLE 1,Cria o dicionário de configuração dos bureaus
def build_data_bureau(nr_cnpj_target_file_prefix, nm_gbd, nr_cnpj_source_file_prefix, 
               ds_crypto_pub_key_from_gbd, ds_crypto_pub_key_for, 
               ds_crypto_pvt_key_for_gbd, ds_crypto_pwd_pvt_key_for_gbd):
  """
  Cria e retorna um dicionário de configuração para um bureau de dados.
  Este método constrói um dicionário com chaves específicas que representam 
  parâmetros de configuração para a troca segura de dados com um Global Data Bureau (GBD). 
  Os parâmetros incluem prefixos de arquivos, nome do GBD e chaves criptográficas para 
  criptografia e decriptografia de informações.
  Args:
    nr_cnpj_target_file_prefix (str): Prefixo para o nome do arquivo de CNPJs de destino.
    nm_gbd (str): Nome do Global Data Bureau.
    nr_cnpj_source_file_prefix (str): Prefixo para o nome do arquivo de CNPJs de origem.
    ds_crypto_pub_key_from_gbd (str): Chave pública fornecida pelo GBD para criptografar.
    ds_crypto_pub_key_for (str): Chave pública para o GBD usar ao criptografar dados para nós.
    ds_crypto_pvt_key_for_gbd (str): Chave privada para o GBD usar para decriptografar dados.
    ds_crypto_pwd_pvt_key_for_gbd (str): Senha para a chave privada.
  Returns:
    dict: Um dicionário contendo os parâmetros de configuração do bureau de dados.
  """
  return {
    "NR_CNPJ_TARGET_FILE_PREFIX": nr_cnpj_target_file_prefix,
    "NM_GBD": nm_gbd,
    "NR_CNPJ_SOURCE_FILE_PREFIX": nr_cnpj_source_file_prefix,
    "DS_CRYPTO_PUB_KEY_FROM_GBD": ds_crypto_pub_key_from_gbd,
    "DS_CRYPTO_PUB_KEY_FOR_GBD": ds_crypto_pub_key_for,
    "DS_CRYPTO_PVT_KEY_FOR_GBD": ds_crypto_pvt_key_for_gbd,
    "DS_CRYPTO_PWD_PVT_KEY_FOR_GBD": ds_crypto_pwd_pvt_key_for_gbd
}

# COMMAND ----------

# DBTITLE 1,Cria e retorna um dicionário de configuração para um tipo de arquivo de dados
def build_data_file_type(sg_file_prefix, qt_max_zip_size_mb, qt_max_rows):
  """
  Cria e retorna um dicionário de configuração para um tipo de arquivo de dados.
  Este método constrói um dicionário que define as propriedades e limites
  para um tipo específico de arquivo de dados que será processado ou gerado.
  Isso inclui um prefixo para o nome do arquivo, o tamanho máximo do arquivo compactado
  e o número máximo de linhas permitidas.
  Args:
    sg_file_prefix (str): O prefixo do nome do arquivo (ex: "CNPJ_INFO_").
    qt_max_zip_size_mb (int): O tamanho máximo permitido para o arquivo .zip, em megabytes.
    qt_max_rows (int): O número máximo de linhas (registros) que o arquivo pode conter.
  Returns:
    dict: Um dicionário contendo as configurações para o tipo de arquivo.
  """
  return {
    "SG_FILE_PREFIX": sg_file_prefix,
    "QT_MAX_ZIP_SIZE_MB": qt_max_zip_size_mb,
    "QT_MAX_ROWS": qt_max_rows
  }

# COMMAND ----------

def consolidate_data_for_spark(*args):
    """
    Consolida múltiplos dicionários de dados em um único dicionário de listas.
    Args:
        *args: Um número variável de dicionários, cada um representando uma linha de dados.
    Returns:
        Um dicionário onde as chaves são os nomes das colunas e os valores são listas
        contendo os dados de todas as "linhas".
    """
    if not args:
        return {}

    # Pega as chaves (nomes das colunas) do primeiro dicionário
    keys = args[0].keys()
    
    # Inicializa um dicionário de listas para armazenar os dados consolidados
    consolidated_data = {key: [] for key in keys}

    # Itera sobre cada dicionário de dados (cada "linha")
    for data_dict in args:
        # Itera sobre as chaves e valores de cada dicionário
        for key, value in data_dict.items():
            # Adiciona o valor à lista correspondente no dicionário consolidado
            consolidated_data[key].append(value)
            
    return consolidated_data

# COMMAND ----------

# DBTITLE 1,Gera os dados iniciais dos bureaus
data_boa_vista = build_data_bureau(
    "11725176000127",
    "BOA VISTA/EQUIFAX",
    "61856571001350",
    "CADPOS-BOAVISTA-PUB-KEY-PGP",
    "CADPOS-COMGAS-PUB-KEY-PGP",
    "CADPOS-COMGAS-PVT-KEY-PGP",
    "CADPOS-COMGAS-PWD-PVT-KEY-PGP",
)

data_quod = build_data_bureau(
    "28042871000197",
    "QUOD",
    "61856571001350",
    "CADPOS-QUOD-PUB-KEY-PGP",
    "CADPOS-COMGAS-PUB-KEY-PGP",
    "CADPOS-COMGAS-PVT-KEY-PGP",
    "CADPOS-COMGAS-PWD-PVT-KEY-PGP",
)

data_serasa = build_data_bureau(
    "62173620000180",
    "SERASA",
    "61856571001350",
    "CADPOS-SERASA-PUB-KEY-PGP",
    "CADPOS-COMGAS-PUB-KEY-PGP",
    "CADPOS-COMGAS-PVT-KEY-PGP",
    "CADPOS-COMGAS-PWD-PVT-KEY-PGP",
)

data_spc_brasil = build_data_bureau(
    "29341643000180",
    "SPC BRASIL",
    "61856571001350",
    "CADPOS-SPC-PUB-KEY-PGP",
    "CADPOS-COMGAS-PUB-KEY-PGP",
    "CADPOS-COMGAS-PVT-KEY-PGP",
    "CADPOS-COMGAS-PWD-PVT-KEY-PGP",
)

data_spc_transunion = build_data_bureau(
    "03870719000171",
    "TRANSUNION",
    "61856571001350",
    "CADPOS-TRANSUNION-PUB-KEY-PGP",
    "CADPOS-COMGAS-PUB-KEY-PGP",
    "CADPOS-COMGAS-PVT-KEY-PGP",
    "CADPOS-COMGAS-PWD-PVT-KEY-PGP",
)

data_dict_bureau = consolidate_data_for_spark(
    data_boa_vista, data_quod, data_serasa, data_spc_brasil, data_spc_transunion
)
data_rows = list(zip(*data_dict_bureau.values()))

# COMMAND ----------

# DBTITLE 1,Cria a estrutura de dados do dataframe
# Cria a estrutura de dados do dataframe dos bureaus
schema = StructType([
    StructField("NR_CNPJ_TARGET_FILE_PREFIX",       StringType(), True),
    StructField("NM_GBD",                           StringType(), True),
    StructField("NR_CNPJ_SOURCE_FILE_PREFIX",       StringType(), True),
    StructField("DS_CRYPTO_PUB_KEY_FROM_GBD",       StringType(), True),
    StructField("DS_CRYPTO_PUB_KEY_FOR_GBD",        StringType(), True),
    StructField("DS_CRYPTO_PVT_KEY_FOR_GBD",        StringType(), True),
    StructField("DS_CRYPTO_PWD_PVT_KEY_FOR_GBD",    StringType(), True),
])

# COMMAND ----------

# DBTITLE 1,Cria o dataframe dos bureaus
df_bureau = spark.createDataFrame(data_rows, schema=schema)

# COMMAND ----------

# DBTITLE 1,Gera os dados dos arquivos do cadastro positivo
acpt103 = build_data_file_type("ACPT103", 100, 1000000)
acpt110 = build_data_file_type("ACPT110", 100, 1000000)
acpt112 = build_data_file_type("ACPT112", 100, 1000000)
acpt113 = build_data_file_type("ACPT113", 100, 1000000)

acpt107 = build_data_file_type("ACPT107", 100, 1000000)
acpt109 = build_data_file_type("ACPT109", 100, 1000000)
acpt111 = build_data_file_type("ACPT111", 100, 1000)
acpt115 = build_data_file_type("ACPT115", 100, 1000000)

data_dict_file_type = consolidate_data_for_spark(acpt103, acpt110, acpt112, acpt113, acpt107, acpt109, acpt111, acpt115)
data_rows_file_type = list(zip(*data_dict_file_type.values()))

# COMMAND ----------

# DBTITLE 1,Cria a estrutura de dados do dataframe dos arquivos
# Cria a estrutura de dados do dataframe dos arquivos
schema_file_type = StructType([
    StructField("SG_FILE_PREFIX",       StringType(),   True),
    StructField("QT_MAX_ZIP_SIZE_MB",   LongType(),     True),
    StructField("QT_MAX_ROWS",          LongType(),     True)
])

# COMMAND ----------

# DBTITLE 1,Cria o dataframe dos arquivos
df_file_type = spark.createDataFrame(data_rows_file_type, schema=schema_file_type)

# COMMAND ----------

# DBTITLE 1,Realiza o cross join entre os dataframes
# Realiza o cross join entre os dataframes
cross_join_df = df_bureau.crossJoin(df_file_type)

# COMMAND ----------

# DBTITLE 1,Realiza a criação das colunas necessárias de configuração do processo
# Realiza a criação das colunas necessárias de configuração do processo
cross_join_df = (cross_join_df
    .withColumn("GBD_CONFIG",
        when(col("NM_GBD") == "BOA VISTA/EQUIFAX", lit("boavista"))
        .when(col("NM_GBD") == "QUOD", lit("quod"))
        .when(col("NM_GBD") == "SERASA", lit("serasa"))
        .when(col("NM_GBD") == "SPC BRASIL", lit("spc"))
        .when(col("NM_GBD") == "TRANSUNION", lit("transunion"))
        .otherwise(lit("INDEFINIDO")) 
    )
)

cross_join_df = (
  cross_join_df
  .withColumn("DS_JSON_ERROR_DIR", lit(""))
  .withColumn("DS_OUTPUT_DIR", lit(f"{base_dir}/output"))
  .withColumn("DS_ERROR_DIR", lit(f"{base_dir}/logs/errors/"))
  .withColumn("DS_XSD_PATH", concat(
      lit(dir_schema), 
      lit("XSD_"), 
      col("SG_FILE_PREFIX"), 
      lit(".xsd")
   ))
  .withColumn("DS_PGP_INPUT_LONG_DIR", concat(
      lit(f"{base_dir}/input/"),
      col("SG_FILE_PREFIX"),
      lit("/"),
      col("GBD_CONFIG"),
      lit("/pgp/")
  ))
  .withColumn("DS_PGP_INPUT_SHORT_DIR", concat(
      lit(f"{base_dir}/input/"),
      col("SG_FILE_PREFIX"),
      lit("/pgp/")
  ))
  .withColumn("DS_PGP_OUTPUT_LONG_DIR", concat(
      lit(f"{base_dir}/output/"),
      col("SG_FILE_PREFIX"),
      lit("/"),
      col("GBD_CONFIG"),
      lit("/pgp/")
  ))
  .withColumn("DS_PGP_OUTPUT_SHORT_DIR", concat(
      lit(f"{base_dir}/output/"),
      col("SG_FILE_PREFIX"),
      lit("/pgp/")
  ))
  .withColumn("DS_XML_OUTPUT_LONG_DIR", concat(
      lit(f"{base_dir}/output/"),
      col("SG_FILE_PREFIX"),
      lit("/"),
      col("GBD_CONFIG"),
      lit("/xml/")
  ))
  .withColumn("DS_XML_OUTPUT_SHORT_DIR", concat(
      lit(f"{base_dir}/output/"),
      col("SG_FILE_PREFIX"),
      lit("/xml/")
  ))
  .withColumn("DS_XML_INPUT_LONG_DIR", concat(
      lit(f"{base_dir}/input/"),
      col("SG_FILE_PREFIX"),
      lit("/"),
      col("GBD_CONFIG"),
      lit("/xml/")
  ))
  .withColumn("DS_XML_INPUT_SHORT_DIR", concat(
      lit(f"{base_dir}/input/"),
      col("SG_FILE_PREFIX"),
      lit("/xml/")
  ))
  .withColumn("DS_ZIP_OUTPUT_LONG_DIR", concat(
      lit(f"{base_dir}/output/"),
      col("SG_FILE_PREFIX"),
      lit("/"),
      col("GBD_CONFIG"),
      lit("/zip/")
  ))
  .withColumn("DS_ZIP_OUTPUT_SHORT_DIR", concat(
      lit(f"{base_dir}/output/"),
      col("SG_FILE_PREFIX"),
      lit("/zip/")
  ))
  .withColumn("DS_ZIP_INPUT_LONG_DIR", concat(
      lit(f"{base_dir}/input/"),
      col("SG_FILE_PREFIX"),
      lit("/"),
      col("GBD_CONFIG"),
      lit("/zip/")
  ))
  .withColumn("DS_ZIP_INPUT_SHORT_DIR", concat(
      lit(f"{base_dir}/input/"),
      col("SG_FILE_PREFIX"),
      lit("/zip/")
  ))
  .withColumn("DS_PGP_OUTPUT_LONG_DIR_ADF", concat(
      lit(f"{base_dir_adf}/output/"),
      col("SG_FILE_PREFIX"),
      lit("/"),
      col("GBD_CONFIG"),
      lit("/pgp/")
  ))
  .withColumn("DS_PGP_INPUT_LONG_DIR_ADF", concat(
      lit(f"{base_dir_adf}/input/"),
      col("SG_FILE_PREFIX"),
      lit("/"),
      col("GBD_CONFIG"),
      lit("/pgp/")
  ))
  .withColumn("DT_HR_CARGA", current_timestamp())
  
).drop("GBD_CONFIG")

# COMMAND ----------

# DBTITLE 1,Visualizando o dataframe final
# Visualizando o dataframe final e suas caracteristicas
# cross_join_df.printSchema()
# display(cross_join_df)

# COMMAND ----------

# DBTITLE 1,Persistindo dados
cross_join_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(target_table)

# COMMAND ----------

# DBTITLE 1,Adicionando comentário na tabela
comentario = "Contêm os parâmetros de configuração dos processos de arquivos do Cadastro Positivo, permitindo o controle e a automação dos fluxos de dados entre sistemas e parceiros."

command = f"COMMENT ON TABLE {target_table} IS '{comentario}'"
spark.sql(command)

# COMMAND ----------

# DBTITLE 1,Metodo de comentário nas tabelas
def add_comment(column, comentario):
  command = f"ALTER TABLE  {target_table} CHANGE COLUMN {column} COMMENT '{comentario}'"
  spark.sql(command)

# COMMAND ----------

# DBTITLE 1,Aplicando comentário nas tabelas
add_comment("NR_CNPJ_TARGET_FILE_PREFIX",  "Número do CNPJ do prefixo do arquivo alvo.")
add_comment("NM_GBD",  "Nome do Gestor de Banco de Dados (Bureaux)")
add_comment("SG_FILE_PREFIX", "Sigla/Prefixo do arquivo") 
add_comment("QT_MAX_ZIP_SIZE_MB", "Quantidade máxima do tamanho do arquivo ZIP em MB")
add_comment("QT_MAX_ROWS", "Quantidade máxima de linhas")
