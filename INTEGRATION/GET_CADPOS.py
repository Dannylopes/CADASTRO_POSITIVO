# Databricks notebook source
# MAGIC %md
# MAGIC > *Processo de recebimento de dados através do WSO2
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
# MAGIC
# MAGIC ### O que é?
# MAGIC à definir
# MAGIC
# MAGIC ### Finalidade
# MAGIC à definir
# MAGIC

# COMMAND ----------

# DBTITLE 1,Importando as bibliotecas necessárias
import json
import logging
from pyspark.sql import SparkSession
from pyspark.sql import DataFrame
from pyspark.sql.types import StringType
from pyspark.sql.functions import col, struct, collect_list, to_json, lit, coalesce

# COMMAND ----------

# DBTITLE 1,Carregando o notebook de constantes
# MAGIC %run /Repos/NIE/NIE_DATABRICKS/15-LOADER/LIB/loader_constants

# COMMAND ----------

#%run ../../CADASTRO_POSITIVO/XML_GENERATOR/UTILITY/xml_generator_config

# COMMAND ----------

#%run ../../CADASTRO_POSITIVO/XML_GENERATOR/UTILITY/xml_generator_utility

# COMMAND ----------

# DBTITLE 1,Carregando o notebook de integração com o WSO2
# MAGIC %run ../../../06-LIB/04-WSO2/class_integra_wso2

# COMMAND ----------

#Pegar os atributos necessários
URL_HOST_API_GATEWAY = dbutils.secrets.get(scope="key-vault-secrets", key="URL-API-WSO2")
CLIENT_ID = dbutils.secrets.get(scope="key-vault-secrets", key="WSO2-API-CLIENT-ID")
CLIENT_SECRET = dbutils.secrets.get(scope="key-vault-secrets", key="WSO2-API-CLIENT-SECRET")
URL_API_CONTEXT_POST = "/processos/1.0.0/cadastro-positivo/query"
CHUNK_SIZE = 500

# COMMAND ----------

# DBTITLE 1,Carregando bibliotecas e Criação da Sessão Spark
spark = SparkSession.builder.appName("CadastroPositivo").getOrCreate()


# COMMAND ----------

# DBTITLE 1,Configuração do logging para registrar informações do processamento
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)             

# COMMAND ----------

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
  
  # Registros diferente de novos, será utilizado no processo
  # soql_query = """SELECT Id, Origin,GBDManager__c, UniqueDisputeNumber__c, AccountType__c,DateTimeReceived__c,
  #                       ClassificationReason__c, ContractNumber__c,InvoiceNumber__c,Justification__c,
  #                       DisputeReply__c, CustomerType__c, CustomerId__c, CreatedDate 
  #                  FROM Case
  #                 WHERE RecordType.Name = 'Cadastro Positivo' """

  # Registros diferente de novos, será utilizado no processo
  #soql_query = """SELECT Id, Origin,GBDManager__c, UniqueDisputeNumber__c, AccountType__c,DateTimeReceived__c,
  #                       ClassificationReason__c, ContractNumber__c,InvoiceNumber__c,Justification__c,
  #                       DisputeReply__c, CustomerType__c, CustomerId__c, CreatedDate 
  #                  FROM Case
  #                 WHERE RecordType.Name = 'Cadastro Positivo' and status != 'Novo' 
  #                   AND CreatedDate = LAST_90_DAYS  """

  # Registros novos, somente para validação
  soql_query = """SELECT Id, Origin,GBDManager__c, UniqueDisputeNumber__c, AccountType__c,DateTimeReceived__c,
                         ClassificationReason__c, ContractNumber__c,InvoiceNumber__c,Justification__c,
                         DisputeReply__c, CustomerType__c, CustomerId__c, CreatedDate 
                    FROM Case
                   WHERE RecordType.Name = 'Cadastro Positivo' """

  wso2_integrator.get_data(soql_query, URL_API_CONTEXT_POST)
  logger.info("✅ Dados enviado para o serviço do WSO2 com sucesso!")

except Exception as e:
  error_msg = f"❌ Problemas ao enviar dados para o serviço do WSO2. Error: {str(e)}"
  logger.error(error_msg)
  raise Exception(error_msg)
