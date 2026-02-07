# Databricks notebook source
# MAGIC %md
# MAGIC > *Processo de envio de dados através do WSO2
# MAGIC
# MAGIC | Camada      | Domínio     | Entidade    |
# MAGIC | ----------  | ----------  | ----------  |
# MAGIC | Serving     | CADPOS      | Envio de dados     |
# MAGIC
# MAGIC
# MAGIC > *Histórico de Alterações*
# MAGIC
# MAGIC | Time      | Projeto               | Autor                                   | Data               | Descrição                                                              |
# MAGIC |-----------|-----------------------|-----------------------------------------|--------------------|------------------------------------------------------------------------|
# MAGIC | ESS       | Cadastro Positivo     | Rodrigo Luiz Soares  |   09/06/2025       | Desenvolvimento inicial do notebook |
# MAGIC
# MAGIC
# MAGIC ## 📄 Descrição do processamento
# MAGIC Processo de envio de dados das contestações do cadastro positivo para a SalesForce utilizando o barramento do WSO2
# MAGIC
# MAGIC

# COMMAND ----------

# DBTITLE 1,Importando as bibliotecas necessárias
import json
import logging
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql import DataFrame

from pyspark.sql.types import (
  StructType, StructField, StringType, ArrayType, BooleanType, IntegerType, MapType
)

from pyspark.sql.functions import (
  col, struct, collect_list, to_json, lit, coalesce, from_json, explode, substring_index, explode, split, concat, date_format,
  current_timestamp, regexp_replace, lpad
)


# COMMAND ----------

# DBTITLE 1,Carregando o notebook de constantes
# MAGIC %run /Repos/NIE/NIE_DATABRICKS/15-LOADER/LIB/loader_constants

# COMMAND ----------

# DBTITLE 1,Carregando configurações do cadpos
# MAGIC %run ../../CADASTRO_POSITIVO/XML_GENERATOR/UTILITY/xml_generator_config

# COMMAND ----------

# DBTITLE 1,Carregando utilitário do cadpos
# MAGIC %run ../../CADASTRO_POSITIVO/XML_GENERATOR/UTILITY/xml_generator_utility

# COMMAND ----------

# DBTITLE 1,Carregando integração com o WSO2
# MAGIC %run ../../../06-LIB/04-WSO2/class_integra_wso2

# COMMAND ----------

# DBTITLE 1,Variáveis de serviço WSO2
#Pegar os atributos necessários
URL_HOST_API_GATEWAY = dbutils.secrets.get(scope="key-vault-secrets", key="URL-API-WSO2")
CLIENT_ID = dbutils.secrets.get(scope="key-vault-secrets", key="WSO2-API-CLIENT-ID")
CLIENT_SECRET = dbutils.secrets.get(scope="key-vault-secrets", key="WSO2-API-CLIENT-SECRET")
URL_API_CONTEXT_POST = "/processos/1.0.0/cadastro-positivo/composite/graph"


# COMMAND ----------

# DBTITLE 1,Carregando bibliotecas e Criação da Sessão Spark
spark = SparkSession.builder.appName("CadastroPositivo").getOrCreate()

logger.info("Instanciando o XMLGeneratorUtility e PyXMLGenerator...")
xml_util = XMLGeneratorUtility(spark)
file_prefix = xml_util.Parameters.FilePrefix(xml_util.Parameters.FilePrefix.FILE_113.value)

table_name ="tb_cadpos_acpt113_contestacoes_controle"
nome_tabela_raw  = f"{LoaderConstants.DEFAULT_CATALOG}.{XMLGeneratorUtility.Parameters.Schemas.SCHEMA.value}.{table_name}"

# COMMAND ----------

# DBTITLE 1,Configuração do logging para registrar informações do processamento
# Configuração do logger para registrar as operações e erros
logger = logging.getLogger("ACPT113-Envio-WSO2")
logger.setLevel(logging.INFO)

if not logger.hasHandlers():
    ch = logging.StreamHandler()
    ch.setLevel(logging.INFO)
    formatter = logging.Formatter('%(asctime)s - %(levelname)s - %(message)s')
    ch.setFormatter(formatter)
    logger.addHandler(ch)

# COMMAND ----------

# DBTITLE 1,Monitoramento do processo
def persist_log_info(batch_number, emissor, target_cnpj, id_processo, status_processo, cd_evento):
    """
    Registra o log de processamento de um lote na base de dados de controle.

    Esta função consolida metadados do processo, como informações do emissor, 
    destinatário e status, enviando-os para o registro de log através de 
    uma conexão de banco de dados gerenciada pelo xml_util.

    Args:
        batch_number (int/str): Número da remessa ou lote processado.
        emissor (str): CNPJ do emissor para conversão via xml_util.
        target_cnpj (str): CNPJ do destinatário para conversão via xml_util.
        id_processo (int/str): Identificador único do status (FK_ID_STATUS).
        status_processo (int/str): Código do status atual do processo.
        cd_evento (int): Código do evento relacionado ao log.
        file_prefix (str): Prefixo do arquivo usado para determinar o fluxo.

    Returns:
        None: A função não retorna valor, apenas executa o log ou captura exceção.

    Raises:
        Exception: Captura e loga qualquer erro durante a conexão ou inserção.
    """
    try:

        log_entry = {
            'FK_CD_EVENTO': cd_evento,
            'NR_REMESSA': batch_number,
            'NR_SEQUENCIAL': None,
            'NM_ARQUIVO': None,
            'FK_DESC_EMISSOR': xml_util.Parameters.CNPJ.from_cnpj(emissor) if emissor else None,
            'FK_DESC_DESTINATARIO': xml_util.Parameters.CNPJ.from_cnpj(target_cnpj) if target_cnpj else None,
            'FK_ID_FLUXO': xml_util.Parameters.IdFluxo.from_file_prefix(file_prefix),
            'FK_CD_STATUS_PROCESSO': status_processo, 
            'FK_ID_STATUS': id_processo, 
            'FK_CD_ERRO': None,
            'DT_RECEBIMENTO': datetime.now(),
            'DT_GERACAO': datetime.now(),
            'ORIGEM': 'DATABRICKS'
        }

        conn = xml_util.Parameters.DBConnection(spark)
        conn._log_registry([log_entry])
        logger.info("✅ Resultado do processamento registrado com sucesso")
            
    except Exception as e:
            logger.error(f"❌ Erro ao persistir o log do processamento: {str(e)}")


def success_process():
    """
    Identifica os registros do último processamento e persiste os logs de sucesso.
    
    A função realiza um filtro por ID_FLUXO (1, 2), identifica a data máxima de 
    status (DT_STATUS) e utiliza um Broadcast Join para isolar apenas os lotes 
    mais recentes, registrando-os individualmente na tabela de monitoramento.
    """
    df_contestacoes = spark.table(nome_tabela_raw)    
    df_max_data = df_contestacoes.filter(col("ID_FLUXO").isin(1, 2)).select(max("DT_STATUS").alias("MAX_DT_STATUS"))

    df_ultimo_processo = df_contestacoes.join(
        F.broadcast(df_max_data), 
        df_contestacoes.DT_STATUS == col("MAX_DT_STATUS"), 
        "inner"
    ).filter(col("ID_FLUXO").isin(1, 2))

    records = df_ultimo_processo.select(lpad(col("CnpjGbd"), 14, "0").alias("CnpjGbd"), "NrRms").distinct().collect()

    for record in records:

        persist_log_info(batch_number=int(record["NrRms"]), 
                         emissor=record["CnpjGbd"], 
                         target_cnpj="61856571001350", 
                         id_processo=1, 
                         status_processo=1, 
                         cd_evento=1)
        

def error_process():
    """
    Registra o log de erro para os registros do último processamento.
    
    Localiza os registros mais recentes (baseado na DT_STATUS máxima) para os 
    fluxos 1 e 2, e marca-os com o status de erro (FK_CD_STATUS_PROCESSO = 4) 
    na tabela de monitoramento.
    """
    df_contestacoes = spark.table(nome_tabela_raw)    
    df_max_data = df_contestacoes.select(max("DT_STATUS").alias("MAX_DT_STATUS"))

    df_ultimo_processo = df_contestacoes.join(
        F.broadcast(df_max_data), 
        df_contestacoes.DT_STATUS == col("MAX_DT_STATUS"), 
        "inner"
    )

    records = df_ultimo_processo.select(lpad(col("CnpjGbd"), 14, "0").alias("CnpjGbd"),"NrRms").distinct().collect()

    for record in records:

        persist_log_info(batch_number=int(record["NrRms"]), 
                         emissor=record["CnpjGbd"], 
                         target_cnpj="61856571001350", 
                         id_processo=1, 
                         status_processo=1, 
                         cd_evento=4)

# error_process()
# success_process()

# COMMAND ----------

# DBTITLE 1,Metodo tratamento dataframe
def safe_col_select(df, col_name, alias_name=None, default_value=lit("").cast(StringType())):
    """
    Retorna a coluna se existir. Se não existir, retorna a string vazia ("").
    Se existir, mas o valor for NULL, também retorna a string vazia ("").
    """
    final_col_name = alias_name if alias_name else col_name
    
    if col_name in df.columns:
        # Coluna existe: Usa coalesce para substituir NULL na coluna por ""
        return coalesce(col(col_name).cast(StringType()), lit("")).alias(final_col_name)
    else:
        # Coluna não existe: Retorna o valor padrão de string vazia ("")
        return default_value.alias(final_col_name)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Montando o objeto para enviar para o serviço.

# COMMAND ----------

# DBTITLE 1,Criação dataframe com os dados do processo
logger.info("▶️ Montando tabela do processo")
logger.info(f"✅ Tabela do processo carregada {nome_tabela_raw} com sucesso!")
logger.info("▶️ Gerando o dataframe")
df_contestacoes_controle = spark.table(nome_tabela_raw)
df_entrada = df_contestacoes_controle
df_entrada =  df_entrada.filter(col("ID_FLUXO") == lit("0"))
logger.info("✅ Dataframe gerado com sucesso!")

# Filtro temporário
# df_entrada =  df_entrada.filter(col('NrUncoCta').isin(['618565710001580001', '1757943658748', '516fc235-c122-45b7-a62', '5606', '9001183733633331']))
# df_entrada =  df_entrada.filter(col('NrUncoCta').isin(['1764097309264', '1764097398024']))

# Caso precise visualizar o datagrame
# display(df_entrada)
# return 

logger.info(f"▶️ Etapa 1: Preparando os dados para envio")

data_atual = datetime.now()
data_formatada_string = data_atual.strftime("%Y%m%d%H")

df_entrada = df_entrada.withColumn(
  "CnpjGbd", lpad(col("CnpjGbd"), 14, "0")
).withColumn(
    "TsAclt",
    date_format(
        to_timestamp(
            col("TsAclt"), 
            "ddMMyyyy-HHmmss"  
        ),
        "yyyy-MM-dd'T'HH:mm:ss.SSSXXXX"
    )
).withColumn(
  "JstCta_temp", col("JstCta")
).withColumn(
  "JstCta", split(col("JstCta_temp"), "\\|").getItem(2)
).withColumn(
  "MotivoCategoria", substring_index(col("JstCta_temp"), "|", 1)
).withColumn(
    "NrGbd",
    concat(
        col("CnpjGbd"),
        lit(data_formatada_string)
    )
).withColumn(
    "CdOcrCta", when(
        (col("CdOcrCta").isNull()) | (trim(col("CdOcrCta")) == ""),
        lit("0") 
    ).otherwise(col("CdOcrCta"))
)

logger.info(f"▶️ Etapa 2: Mapeamento de campos necesários para o objeto body!")
body_mapping = {
    "CnpjGbd": "CnpjGbd",
    "NrUncoCta": "NrUncoCta",
    "TipCta": "TipCta",
    "TsAclt": "TsAclt",
    "Opr_NrCtrt": "NrCtrt", 
    "Opr_NrFat": "NrFat",  
    "MotivoCategoria": "MotivoCategoria",
    "JstCta": "JstCta",
    "CdOcrCta": "CdOcrCta",
    "TipCta": "TipCta", 
    "Cli_TipCli": "TipCli",          
    "Cli_IdfcCli": "IdfcCli", 
}

logger.info(f"▶️ Etapa 2: Criando regra de preenchimento para os campos do objeto body!")
body_select_list = [
  safe_col_select(df_entrada, original_name, alias_name)
  for original_name, alias_name in body_mapping.items()
]

logger.info(f"▶️ Etapa 4: Criando a estrutura do body, de cada registro!")
df_body = df_entrada.select(
  safe_col_select(df_entrada, "NrGbd", "NrGbd"),
  safe_col_select(df_entrada, "NrUncoCta", "NrContestacao"),
  struct(*body_select_list).alias("body")
)

logger.info(f"▶️ Etapa 5: Criando a estrutura do compositeRequest_item, de cada registro!")
df_composite = df_body.select(
  col("NrGbd"),
  struct(
    concat(
      lit('CADPOS_'), 
      regexp_replace(col("NrContestacao"), "-", "_")
    ).alias("referenceId"),
    col("body").alias("body")
  ).alias("compositeRequest_item")
)

logger.info(f"▶️ Etapa 6: Agrupa por 'Numero_Remessa' e coleta a lista de 'compositeRequest_item'.")
df_graphs = df_composite.groupBy("NrGbd").agg(
  collect_list(col("compositeRequest_item")).alias("compositeRequest")
)

logger.info(f"▶️ Etapa 7: Cria a estrutura 'graph' (com 'graphId' e 'compositeRequest').")
df_graphs_struct = df_graphs.select(
  struct(
    col("NrGbd").alias("graphId"),
    col("compositeRequest")
  ).alias("graph")
)

logger.info(f"▶️ Etapa 8: Agrega todos os 'graphs' em uma lista.")
df_send_data = df_graphs_struct.agg(
  collect_list(col("graph")).alias("graphs")
)

# Caso precise visualizar o datagrame
# display(df_send_data)

# COMMAND ----------

# DBTITLE 1,Envio dataframe WSO2
try:

  logger.info("▶️ Criando a instancia da classe WSO2APIIntegration")
  wso2_integrator = WSO2APIIntegration(
    url_host_api_gateway=URL_HOST_API_GATEWAY,
    client_id=CLIENT_ID,
    client_secret=CLIENT_SECRET,
  )

  logger.info( "▶️ Enviando o data frame para o WSO2")
  logger.info(f"▶️ Url api: {URL_HOST_API_GATEWAY}")
  logger.info(f"▶️ endpoint do serviço: {URL_API_CONTEXT_POST}")
  df_results = wso2_integrator.send_to_wso2_individually(df_send_data, URL_API_CONTEXT_POST, "POST", key_field="graphs").persist()
  
  logger.info(f"✅ Quantidade de constestações enviadas ao WSO2: {df_results.count()}")

  # Caso precise visualizar o datagrame
  # display(df_results)

except Exception as e:
  error_process()
  error_msg = f"❌ Problemas ao enviar dados para o serviço do WSO2. Error: {str(e)}"
  logger.error(error_msg)
  raise Exception(error_msg)


# COMMAND ----------

# DBTITLE 1,Schema return WSO2
body_schema = StructType([
    StructField("id", StringType(), True),
    StructField("success", BooleanType(), True),
    StructField("errors", ArrayType(StructType([
        StructField("message", StringType(), True),
        StructField("errorCode", StringType(), True),
        StructField("fields", ArrayType(StringType()), True)
    ])), True)
])

composite_item_schema = StructType([
    StructField("body", body_schema, True), 
    StructField("httpHeaders", MapType(StringType(), StringType()), True),
    StructField("httpStatusCode", IntegerType(), True),
    StructField("referenceId", StringType(), True)
])

graph_response_schema = StructType([
    StructField("compositeResponse", ArrayType(composite_item_schema), True)
])

graphs_array_schema = ArrayType(StructType([
    StructField("graphId", StringType(), True),
    StructField("graphResponse", graph_response_schema, True),
    StructField("isSuccessful", BooleanType(), True)
]))

# COMMAND ----------

# DBTITLE 1,Armazenando retorno do WSO2
try:

  df_persist = df_results.select(
    explode("graphs").alias("graph"), 
    col("graph.graphId").alias("graphId"),
    explode("graph.compositeRequest").alias("compositeRequest"),
    col("compositeRequest.referenceId").alias("referenceId"),
    col("compositeRequest.body.CnpjGbd").alias("CnpjGbd"),
    col("compositeRequest.body.NrUncoCta").alias("NrUncoCta"),
    col("send_status").alias("status_wso2_integration"), 
    col("send_error_message").alias("error_message_wso2_integration"),
  ).drop("graph", "compositeRequest")

  df_return_wso2 = df_results.withColumn(
    "return_wso2", 
    from_json(col("return"), StructType([StructField("graphs", graphs_array_schema, True)]))
  ).select(
    col("return"),
    explode(col("return_wso2.graphs")).alias("graph"),
    explode(col("graph.graphResponse.compositeResponse")).alias("compositeResponse"),
    col("graph.graphId").alias("graphId"),
    col("compositeResponse.referenceId").alias("referenceId"),
    col("compositeResponse.body.id").alias("idSalesForce"),
    col("graph.isSuccessful").alias("salesForceStatus"),
    col("compositeResponse.httpStatusCode").alias("SaleshttpStatusCode")
  ).drop("return", "graph", "compositeResponse")

  table_name_wso2 ="tb_cadpos_acpt113_contestacoes_envio_wso2"
  schema = XMLGeneratorUtility.Parameters.Schemas.SCHEMA.value
  path_wso2 = f"{LoaderConstants.DEFAULT_CATALOG}.{schema}.{table_name_wso2}"

  df_persist = df_persist.join(df_return_wso2, on=["graphId", "referenceId"], how="left")
  # df_persist.write.format("delta").mode("append").saveAsTable(path_wso2)

  # Caso precise visualizar o datagrame
  # display(df_persist)

except Exception as e:
  error_process()
  error_msg = f"❌ Problemas enviar dados para tabela de log referente a integração entre databricks e WSO2 . Error: {str(e)}"
  logger.error(error_msg)
  raise Exception(error_msg)


# COMMAND ----------

# MAGIC %md
# MAGIC ## Atualizando a tabela de controle da contestação

# COMMAND ----------

# DBTITLE 1,Atualizando a tabela de controle

def update_table_control(salesForceStatus: bool, id_fluxo: int):
  """
  Atualiza o status das contestações na tabela de controle e registra o histórico.

  O processo consiste em:
  Filtrar resultados baseados no status de envio ao Salesforce.
  Identificar registros correspondentes na tabela de controle (Join).
  Inserir os registros modificados na tabela de histórico (Audit Trail).
  Executar o UPDATE via Spark SQL na tabela principal para refletir o novo fluxo.

  Status para controle do envio de dados ao sales force e aos bureaus ID_FLUXO
  1 - Enviado para SalesForce (Quem faz este update é o processo ACPT113_SEND_DATA_WSO2_SF);
  2 - Erro ao enviar a contestação SalesForce (Quem faz este update é o processo ACPT113_SEND_DATA_WSO2_SF);
  3 - Enviado para o Bureau, mas a contestação não foi encerrada;
  4 - Contestação enviada para os Bureaus e a mesma foi encerrada (5,7 e 8);

  Args:
      salesForceStatus (bool): Status de sucesso/falha do envio ao Salesforce.
      id_fluxo (int): Novo ID de fluxo a ser atribuído (1 a 4 conforme regra de negócio).

  Raises:
      Exception: Em caso de falha, dispara o error_process() e propaga o erro.
  """
  try:
    logger.info("▶️ Gerando o dataframe para atualizar o contestacoes_controle")
    df_wso2_result = df_persist.filter(col("salesForceStatus") == salesForceStatus)

    conditional_join = [
      df_contestacoes_controle.CnpjGbd == regexp_replace(df_wso2_result.CnpjGbd, r'^0+', ''),
      df_contestacoes_controle.NrUncoCta == df_wso2_result.NrUncoCta
    ]
      
    df_update_contestacoes_controle = (
      df_contestacoes_controle.join(df_wso2_result, on=conditional_join, how="inner")
      .select(df_contestacoes_controle["*"])
    )
    logger.info("✅ Dataframe para atualizar o contestacoes_controle gerado com sucesso!")

    if df_update_contestacoes_controle.count() == 0:
      logger.info("❗️ Não há contestações para atualizar!")
      return
    
    df_hist_persist = df_update_contestacoes_controle
    logger.info("▶️ Atualizando a tabela de histórico de contestacoes_controle")
    df_hist_persist = df_hist_persist.withColumn("CdOcrCta", col("CdOcrCta").cast("int") ) \
    .withColumn("ID_FLUXO", lit(id_fluxo) ) \
    .withColumn( "DT_STATUS", current_date())

    control_hist_table_name  = f"{LoaderConstants.DEFAULT_CATALOG}.{XMLGeneratorUtility.Parameters.Schemas.SCHEMA.value}.tb_cadpos_acpt113_contestacoes_controle_hist"

    colunas_target = spark.table(control_hist_table_name).columns
    df_final_hist = df_hist_persist.select(*colunas_target)
    
    df_final_hist.write.format("delta").mode("append").saveAsTable(control_hist_table_name)    
    logger.info("✅ Atualização da tabela de histórico de contestacoes_controle realizada com sucesso")

    logger.info("▶️ Iniciando o update da tabela de contestacoes_controle")
    df_update_contestacoes_controle.createOrReplaceTempView("origem_update_view")

    sql_update = f"""
        UPDATE {nome_tabela_raw} AS destino
        SET
          ID_FLUXO = {id_fluxo},
          DT_STATUS = current_date()
        WHERE EXISTS (
            SELECT 1 
            FROM origem_update_view AS o
            WHERE o.CnpjGbd = destino.CnpjGbd 
              AND o.NrUncoCta = destino.NrUncoCta
        )
    """

    spark.sql(sql_update)
    logger.info("✅ Update realizado com sucesso!")
  except Exception as e:
    error_process()
    logger.error(f"❌ Problemas ao enviar dados para o serviço do WSO2. Error: {str(e)}", exc_info=True)
    raise e  

update_table_control(True, 1)
update_table_control(False, 2)
success_process()