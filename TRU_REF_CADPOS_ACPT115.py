# Databricks notebook source
# MAGIC %md
# MAGIC >  *Processo de Geração do Arquivo ACPT115 - Configuração da Fonte*
# MAGIC
# MAGIC | Camada      | Domínio     | Entidade    |
# MAGIC | ----------  | ----------  | ----------  |
# MAGIC | Serving     | CADPOS      | ACPT115     |
# MAGIC
# MAGIC
# MAGIC > *Histórico de Alterações*
# MAGIC
# MAGIC | Time      | Projeto               | Autor                                   | Data               | Descrição                                                              |
# MAGIC |-----------|-----------------------|-----------------------------------------|--------------------|------------------------------------------------------------------------|
# MAGIC | ESS       | Cadastro Positivo     | Rodrigo Luiz Soares|   18/10/2025       | Desenvolvimento inicial do notebook                                    |
# MAGIC
# MAGIC ## 📄 Descrição do Arquivo ACPT115
# MAGIC
# MAGIC ### O que é?
# MAGIC
# MAGIC O ACPT115 é o arquivo utilizado pelo Participante (TELCO) para responder a contestações ou solicitações de ajustes de informações que foram registradas no Cadastro Positivo.
# MAGIC
# MAGIC ### Finalidade
# MAGIC - Sua utilidade é transmitir a resposta oficial sobre as contestações aos GBD's feitas pelos consumidores ou empresas sobre as informações de crédito e adimplemento que estão registradas;
# MAGIC - ACPT113: Informa Relação de Contestações em Aberto para Telco: Este arquivo é enviado pela Plataforma do Cadastro Positivo do GBD para o Participante (TELCO). Ele contém a lista das contestações que foram recebidas e que a TELCO precisa analisar e responder.
# MAGIC - ACPT115: Participante (TELCO) Responde Contestações: Este arquivo é gerado pela TELCO e enviado de volta para os GBD. Ele contém as respostas para as contestações listadas no arquivo ACPT113, indicando se a informação contestada deve ser alterada ou mantida.
# MAGIC - Portanto, o ACPT115 é a resposta que é gerada com base nas solicitações/contestações recebidas no arquivo ACPT113.
# MAGIC

# COMMAND ----------

# DBTITLE 1,carregando loarder constantes
# MAGIC %run /Repos/NIE/NIE_DATABRICKS/15-LOADER/LIB/loader_constants

# COMMAND ----------

# DBTITLE 1,carregando xml generator config
# MAGIC %run ../CADASTRO_POSITIVO/XML_GENERATOR/UTILITY/xml_generator_config

# COMMAND ----------

# DBTITLE 1,carregando xml generator utility
# MAGIC %run ../CADASTRO_POSITIVO/XML_GENERATOR/UTILITY/xml_generator_utility

# COMMAND ----------

# DBTITLE 1,Carrega o notebook de configuração
# MAGIC %run ../CADASTRO_POSITIVO/XML_GENERATOR/CORE/xml_generator

# COMMAND ----------

# DBTITLE 1,Carregando classe de integração com o WSO2
# MAGIC %run ../../06-LIB/04-WSO2/class_integra_wso2

# COMMAND ----------

# DBTITLE 1,Carregando variáveis do WSO2
#Pegar os atributos necessários
URL_HOST_API_GATEWAY = dbutils.secrets.get(scope="key-vault-secrets", key="URL-API-WSO2")
CLIENT_ID = dbutils.secrets.get(scope="key-vault-secrets", key="WSO2-API-CLIENT-ID")
CLIENT_SECRET = dbutils.secrets.get(scope="key-vault-secrets", key="WSO2-API-CLIENT-SECRET")
URL_API_CONTEXT_POST = "/processos/1.0.0/cadastro-positivo/query"
CHUNK_SIZE = 500

#Variáveis do processo
catalog_schema  = f"{LoaderConstants.DEFAULT_CATALOG}.{XMLGeneratorUtility.Parameters.Schemas.SCHEMA.value}"
control_table_name  = f"{catalog_schema}.tb_cadpos_acpt113_contestacoes_controle"
control_hist_table_name  = f"{catalog_schema}.tb_cadpos_acpt113_contestacoes_controle_hist"

filter_status_salesForce = ["5", "7", "8"]

# COMMAND ----------

# DBTITLE 1,Criação da Sessão Spark
spark = SparkSession.builder.appName("CadastroPositivo").getOrCreate()

# COMMAND ----------

# DBTITLE 1,Configuração do logging para registrar informações do processamento
# Configuração do logger para registrar as operações e erros
logger = logging.getLogger("ACPT115")
logger.setLevel(logging.INFO)

if not logger.hasHandlers():
    ch = logging.StreamHandler()
    ch.setLevel(logging.INFO)
    formatter = logging.Formatter('%(asctime)s - %(levelname)s - %(message)s')
    ch.setFormatter(formatter)
    logger.addHandler(ch)

# COMMAND ----------

# DBTITLE 1,Realizando a consulta no Sales force através do WSO2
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
  soql_query = """SELECT Id, Origin, GBDManager__c, UniqueDisputeNumber__c, AccountType__c, DateTimeReceived__c,
                         ClassificationReason__c, ContractNumber__c, InvoiceNumber__c, Justification__c,
                         DisputeReply__c, CustomerType__c, CustomerId__c, CreatedDate 
                    FROM Case
                   WHERE RecordType.Name = 'Cadastro Positivo' and status != 'Novo' 
                     AND CreatedDate = LAST_90_DAYS  """

  api_return = wso2_integrator.get_data(soql_query, URL_API_CONTEXT_POST)
  logger.info("✅ Dados recebidos do serviço do WSO2 com sucesso!")

  logger.info("▶️ Criando dataframe")
  df_api_return = spark.createDataFrame(api_return)
  logger.info("✅ Dataframe criado com sucesso!")

except Exception as e:
  error_msg = f"❌ Problemas ao enviar dados para o serviço do WSO2. Error: {str(e)}"
  logger.error(error_msg)
  raise Exception(error_msg)

# COMMAND ----------

# DBTITLE 1,Temporário visualizando dados do Sales force
# Caso necessário visualizar o dataframe gerado
# display(df_api_return)

# COMMAND ----------

# DBTITLE 1,Realizando a transformações do dados do Sales force
df_115_full = df_api_return.select(     
    col("GBDManager__c").alias("CnpjGbd"),
    col('CustomerType__c').alias("TipCli"),
    col('DisputeReply__c').alias("CdOcrCta"),   
    col("Justification__c").alias("ObsCta"),
    col("CustomerId__c").alias("IdfcCli"),
    col("ContractNumber__c").alias("NrCtrt"),
    col("InvoiceNumber__c").alias("NrFatCta"),
    col("UniqueDisputeNumber__c").alias("NrUncoCta"),
    col("AccountType__c").alias("TipCta"),
    col('DateTimeReceived__c').alias("TsAclt")
)

df_115_full = df_115_full.withColumn(
    "TsAclt",
    date_format(
        to_timestamp(col("TsAclt"), "yyyy-MM-dd'T'HH:mm:ss.SSSZ"), 
        "ddMMyyyy-HHmmss"
    )
).withColumn(
    "TipCli", when(
        (col("TipCli").isNull()) | (trim(col("TipCli")) == ""),
        lit("1") 
    ).otherwise(col("TipCli"))
)

# Caso necessário visualizar o dataframe gerado
# display(df_115_full)

# COMMAND ----------

# DBTITLE 1,Carregando as bibliotecas do framework do cadastro positivo
logger.info("Instanciando o XMLGeneratorUtility e PyXMLGenerator...")

xml_util = XMLGeneratorUtility(spark)
xml_framework = PyXMLGenerator(spark)

# Carregando as configurações do XML
logger.info(f"Carregando configurações da tabela {xml_util.Parameters.Tables.CONFIG.value}...")
xml_util.load_config(xml_util.Parameters.Tables.CONFIG.value)
config_gbds = xml_util.get_config(xml_util.Parameters.FilePrefix.FILE_115.value)
logger.info(f"Configurações carregadas com sucesso da tabela {xml_util.Parameters.Tables.CONFIG.value}")

# COMMAND ----------

# DBTITLE 1,Metodo responsável por gerar o arquivo do SGBD

def process_xml_generator_by_sgbd(df, cnpj_sgdb, unique_batch_number):

    # Criando o DataFrame Spark e configurando os utilitários
    try:
        
        # Lógica de criação do número do lote e sequência de remessa
        file = 1
        seqrms = f"{file:05d}"
        all_batches_success = True
        processed_files_count = 0 
        
        # Gerando o XML com os parâmetros
        logger.info(f"----Iniciando o processo de geração do XML para o arquivo {xml_util.Parameters.FilePrefix.FILE_115.value} ----")

        try:
            # A função xml_generator_process internamente converte o DataFrame para Pandas somente para este lote
            validation_success = xml_framework.xml_generator_process(
                df,
                xml_util.Parameters.FilePrefix.FILE_115.value, 
                unique_batch_number, 
                seqrms,
                cnpj_sgdb
            )
            
            if not validation_success:
                logger.error(f"⚠️ Falha na validação XSD ou nome de arquivo inválido, lote: {file:05d}.")
                all_batches_success = False
            else:        
                logger.info(f"✅ Lote {file:05d} processado com sucesso.")
                processed_files_count += 1

        except Exception as e:
            logger.error(f"❌ Erro ao processar o lote {file:05d}: {e}", exc_info=True)
            all_batches_success = False

        # Só gera o bastão se TODOS os lotes foram processados com sucesso
        if all_batches_success:
            file += 1
            seqrms = f"{file:05d}"

            xml_framework.generate_bastao_xml(
                df,
                xml_util.Parameters.FilePrefix.FILE_115.value,
                unique_batch_number,
                seqrms,
                cnpj_sgdb
            )
            
            logger.info(f"✅ Arquivo bastão de lote {file:05d} processado com sucesso.")
            logger.info(f"✅ Fim do processamento arquivos XML gerados com sucesso {processed_files_count + 1}")
        else:
            logger.error(f"⚠️ Falha na validação de um ou mais lotes, quantidade de arquivos processados: {processed_files_count}")
            logger.error(f"⚠️ Processamento interrompido devido a falhas na validação. Arquivo bastão NÃO foi gerado.")

    except Exception as e:
        logger.error(f"❌ Erro geral no processamento: {e}", exc_info=True)
        raise

# COMMAND ----------

# DBTITLE 1,Metodo que recupera o DtRms e NrRms da tabela de controle da constestação
def get_dtrms_and_nr_rms(gbd_cnpj ) -> (str, str):
  
  try:

    logger.info(f"▶️ Iniciando o processo de recuperação do atributos DtRms e NrRms para o Bureau: {gbd_cnpj}")
    df_control = spark.table(control_table_name)
    
    logger.info( "▶️ Aplicando o filtro e diminui o tramanho do dataframe")
    df_control = df_control.select("CnpjGbd", "DtRms", "NrRms").filter(
      col("CnpjGbd") == lit(gbd_cnpj)
    )

    logger.info( "▶️ Aplicando a agregação no dataframe")
    df_control = df_control.groupBy("CnpjGbd").agg(
      date_format( max(to_date(F.col("DtRms"), "ddMMyyyy")), "ddMMyyyy").alias("max_DtRms"),
      max(F.col("NrRms").cast("int")).alias("max_NrRms")
    )

    logger.info( "▶️ Recuperando dados do dataframe")
    row = df_control.first()
    if row:
        max_dt_rms = row["max_DtRms"]
        max_nr_rms = row["max_NrRms"]
        logger.info(f"✅ Data da remessa {max_dt_rms} e número da remessa {max_nr_rms} foram recuperados com sucesso.")
        return max_dt_rms, max_nr_rms
    else:
        logger.error(f"❌ Nã foi possível recuperar a data de remessa do bureau: {gbd_cnpj}", exc_info=True)
        raise e

  except Exception as e:
    logger.error(f"❌ Erro ao recuperar os dados de Data e número da remessa: {e}", exc_info=True)
    raise e


# COMMAND ----------

# DBTITLE 1,Metodo que atualiza a tabela de controle da contestação
def update_control_table(df_contestation, finished_flag: bool):
  """
  1 - Enviado para SalesForce (Quem faz este update é o processo ACPT113_SEND_DATA_WSO2_SF);
  2 - Erro ao enviar a contestação SalesForce (Quem faz este update é o processo ACPT113_SEND_DATA_WSO2_SF);
  3 - Enviado para o Bureau, mas a contestação não foi encerrada;
  4 - Contestação enviada para os Bureaus e a mesma foi encerrada (5,7 e 8);
  """
  try:
    logger.info("▶️ Gerando o dataframe para atualizar o contestacoes_controle")
    df_contestation = df_contestation.withColumn("Opr_NrCtrt", col("NrCtrt"))\
      .withColumn("CnpjGbd", regexp_replace(col("CnpjGbd"), r"^0+", ""))
    
    if finished_flag:
      status_to_update = 4
      df_contestation = df_contestation.filter(col("CdOcrCta").isin(filter_status_salesForce))
    else:
      status_to_update = 3
      df_contestation = df_contestation.filter(~col("CdOcrCta").isin(filter_status_salesForce))
    
    if df_contestation.count() == 0:
      logger.info(f"⚠️ Nenhuma contestação para atualizar para o Bureau: {gbd_cnpj} - {gbd_name}")   
      return

    df_control_update = spark.table(control_table_name)

    conditional_join = [
        df_control_update.CnpjGbd == regexp_replace(df_contestation.CnpjGbd, r'^0+', ''),
        df_control_update.NrUncoCta == df_contestation.NrUncoCta,
        df_control_update.Opr_NrCtrt.eqNullSafe(df_contestation.Opr_NrCtrt)
    ]
    
    df_control_update = (
      df_control_update.join(df_contestation, on=conditional_join, how="inner")
      .select(df_control_update["*"], df_contestation["CdOcrCta"].alias("CdOcrCtaSF"))
    )
    
    df_control_hist_persist = df_control_update
    logger.info("✅ Dataframe para atualizar dados na tabela o contestacoes_controle gerado com sucesso!")

    logger.info("▶️ Atualizando a tabela de histórico de contestacoes_controle")
    df_control_hist_persist = df_control_hist_persist.drop("CdOcrCta") \
    .withColumnRenamed("CdOcrCtaSF", "CdOcrCta") \
    .withColumn("CdOcrCta", col("CdOcrCta").cast("int") ) \
    .withColumn("ID_FLUXO", lit(status_to_update) ) \
    .withColumn( "DT_STATUS", current_date())

    colunas_target = spark.table(control_hist_table_name).columns
    df_final_hist = df_control_hist_persist.select(*colunas_target)
    df_final_hist.write.format("delta").mode("append").saveAsTable(control_hist_table_name)    
    logger.info("✅ Atualização da tabela de histórico de contestacoes_controle realizada com sucesso")
    
    logger.info("▶️ Iniciando o update da tabela de contestacoes_controle")
    df_control_update.createOrReplaceTempView("source_update_view")

    sql_merge = f"""
        MERGE INTO {control_table_name} AS destino
        USING source_update_view AS origem
        ON destino.CnpjGbd = origem.CnpjGbd 
          AND destino.NrUncoCta = origem.NrUncoCta
          AND destino.Opr_NrCtrt = origem.Opr_NrCtrt
        WHEN MATCHED THEN
          UPDATE SET
            destino.ID_FLUXO = '{status_to_update}',
            destino.CdOcrCta = origem.CdOcrCtaSF,
            destino.DT_STATUS = current_date(),
            destino.DT_RESOLUCAO = CASE 
                WHEN {status_to_update} = 4 THEN current_date() 
                ELSE destino.DT_RESOLUCAO 
            END
    """

    spark.sql(sql_merge)
    logger.info("✅ Update (Merge) realizado com sucesso!")

  except Exception as e:
    logger.error(f"❌ Erro na atualização das tabelas de controle: {e}", exc_info=True)
    raise e


# COMMAND ----------

# DBTITLE 1,Gerando o arquivo 115 para os bureaus
for gbd_config in config_gbds:
  gbd_cnpj = gbd_config["cnpj"]
  gbd_name = gbd_config["gbd_name"]
  source_cnpj = gbd_config["source_cnpj"]
    
  df_115_filter = df_115_full.filter(col("CnpjGbd") == lit(int(gbd_cnpj)))

  logger.info("▶️ Excluindo contestações já enviadas com status de finalizada")
  df_control_with_status_finished = spark.table(control_table_name)
  df_control_with_status_finished = df_control_with_status_finished.filter(col("ID_FLUXO") != lit("4")).select("CnpjGbd", "NrUncoCta")
  df_control_with_status_finished = df_control_with_status_finished.withColumn("CnpjGbd", lpad(col("CnpjGbd"), 14, "0"))
  df_control_with_status_finished = df_control_with_status_finished.dropDuplicates()
  df_115_filter = df_115_filter.join(df_control_with_status_finished, on=['CnpjGbd','NrUncoCta'], how="inner")
    
  record_number = df_115_filter.count()
  
  if record_number > 0:

    logger.info(f"✅ Gerando arquivo(s) para o SGBD: {gbd_cnpj} - {gbd_name}.")
    logger.info(f"✅ Total de registros: {record_number}.")
    
    max_dt_rms, max_nr_rms = get_dtrms_and_nr_rms(int(gbd_cnpj))

    df_115_filter = df_115_filter \
    .withColumn("CnpjIf", lit(source_cnpj)) \
    .withColumn("DtRms", lit(max_dt_rms))

    process_xml_generator_by_sgbd(df_115_filter, xml_util.Parameters.CNPJ.from_cnpj(gbd_cnpj), max_nr_rms)
    
    logger.info("▶️ Atualizando tabelas de controles para as contestações não encerradas")
    update_control_table(df_115_filter, False)

    logger.info("▶️ Atualizando tabelas de controles para as contestações encerradas")
    update_control_table(df_115_filter, True)

  else:
      logger.info(f"⚠️ Não existe registros para enviar para o Bureau: {gbd_cnpj} - {gbd_name}")                                 
  