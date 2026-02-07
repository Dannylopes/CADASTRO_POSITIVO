# Databricks notebook source
# MAGIC %md
# MAGIC >  *Processo de Geração do Arquivo ACPT109 - Configuração da Fonte*
# MAGIC
# MAGIC | Camada      | Domínio     | Entidade    |
# MAGIC | ----------  | ----------  | ----------  |
# MAGIC | Serving     | CADPOS      | ACPT109     |
# MAGIC
# MAGIC
# MAGIC > *Histórico de Alterações*
# MAGIC
# MAGIC | Time      | Projeto               | Autor                                   | Data               | Descrição                                                              |
# MAGIC |-----------|-----------------------|-----------------------------------------|--------------------|------------------------------------------------------------------------|
# MAGIC | ESS       | Cadastro Positivo     | Guilherme Antonio do Nascimento Pimenta                       |   02/06/2025       | Desenvolvimento inicial do notebook                                    |
# MAGIC | ESS       | Cadastro Positivo     | xxxxxxxxxxxxxxxxx                       |   xx/xx/xxxx       | xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx                                     |
# MAGIC
# MAGIC ## 📄 Descrição do Arquivo ACPT109
# MAGIC
# MAGIC ### O que é?
# MAGIC
# MAGIC O ACPT109 é o arquivo de Configuração da Fonte, enviado pelas Fontes (Distribuidoras de Gás Natural) aos Gestores de Bancos de Dados (GBDs), assinados digitalmente e criptografados pela Fonte
# MAGIC
# MAGIC ### Finalidade
# MAGIC - Sua utilidade é transmitir dados de cadastro da própria Fonte, sendo enviado eventualmente ou quando há alterações
# MAGIC - O processamento é validado pelo ACPT110 (retorno) enviado pelos GBDs em D+1, informando sobre o sucesso ou erros
# MAGIC

# COMMAND ----------

# MAGIC %run /Repos/NIE/NIE_DATABRICKS/15-LOADER/LIB/loader_constants

# COMMAND ----------

# MAGIC %run ../CADASTRO_POSITIVO/XML_GENERATOR/UTILITY/xml_generator_config

# COMMAND ----------

# MAGIC %run ../CADASTRO_POSITIVO/XML_GENERATOR/UTILITY/xml_generator_utility

# COMMAND ----------

# MAGIC %run ../CADASTRO_POSITIVO/CONFIG/CADPOS_CONFIG_TABLES

# COMMAND ----------

# DBTITLE 1,Carrega o notebook de configuração
# MAGIC %run ../CADASTRO_POSITIVO/XML_GENERATOR/CORE/xml_generator

# COMMAND ----------

# DBTITLE 1,Criação da Sessão Spark
spark = SparkSession.builder.appName("CadastroPositivo").getOrCreate()

# COMMAND ----------

# DBTITLE 1,Configuração do logging para registrar informações do processamento
logging.basicConfig(level=logging.INFO)           # Define o nível de log para INFO
logger = logging.getLogger("--::   Cadastro Positivo   ::--")              # Cria um logger nomeado para a aplicação

# COMMAND ----------

df = spark.table(f"{LoaderConstants.DEFAULT_CATALOG}.{XMLGeneratorUtility.Parameters.Schemas.SCHEMA.value}.cadpos_configuracao_fonte")

# TABELAS UTILIZADAS
#df = spark.table(f"{LoaderConstants.DEFAULT_CATALOG}.{XMLGeneratorUtility.Parameters.SCHEMAS.value}.cadpos_configuracao_fonte")

# COMMAND ----------

from pyspark.sql.functions import col # Selecionar  DF e Renomear Colunas

df_109 = df.select(
    col("CD_CNPJ_FONTE").alias("CnpjIf"),
    col("CD_CNPJ_GESTOR_BD").alias("CnpjGbd"),
    lit("NR_REMESSA").alias("NrRms"),
    col("NR_SEQUENCIAL_REMESSA").alias("SeqlRms"),
    date_format(col("DT_REMESSA"), "ddMMyyyy").alias("DtRms"),
    col("NM_PRINCIPAL").alias("NmPpl"),
    col("CD_CNPJ_PRINCIPAL").alias("CnpjPpl"),
    col("DS_SITE_PRINCIPAL").alias("SitePpl"),
    col("DS_LOGRADOURO_PRINCIPAL").alias("LgrEndPpl"),
    col("DS_COMPLEMENTO_ENDERECO_PRINCIPAL").alias("CmptEndPpl"),
    col("NM_BAIRRO_PRINCIPAL").alias("BaiEndPpl"),
    col("CD_CEP_PRINCIPAL").alias("CepEndPpl"),
    col("NM_MUNICIPIO_PRINCIPAL").alias("MunEndPpl"),
    col("SG_UF_PRINCIPAL").alias("UfEndPpl"),
    col("NM_CONTATO_PRINCIPAL").alias("NmCttPpl"),
    col("NM_DEPARTAMENTO_CONTATO_PRINCIPAL").alias("DptCttPpl"),
    col("NM_CARGO_CONTATO_PRINCIPAL").alias("CrgCttPpl"),
    col("NR_DDD_TELEFONE_CONTATO_PRINCIPAL").alias("DddTelCttPpl"),
    col("NR_TELEFONE_CONTATO_PRINCIPAL").alias("NrTelCttPpl"),
    col("NR_RAMAL_TELEFONE_CONTATO_PRINCIPAL").alias("RmalTelCttPpl"),
    col("DS_EMAIL_CONTATO_PRINCIPAL").alias("EmaiCttPpl"),
    col("NM_DEPART_ATEND_CONS_PRINCIPAL").alias("DptAtdtCsmoPpl"),
    col("TP_TELEFONE_ATEND_CONS_PRINCIPAL").alias("TipTelAtdtCsmoPpl"),
    col("CD_PAIS_TELEFONE_ATEND_CONS_PRINCIPAL").alias("CdPaisTelAtdtCsmoPpl"),
    col("NR_DDD_TELEFONE_ATEND_CONS_PRINCIPAL").alias("DddTelAtdtCsmoPpl"),
    col("NR_TELEFONE_ATEND_CONS_PRINCIPAL").alias("NrTelAtdtCsmoPpl"),
    col("DS_EMAIL_ATEND_CONS_PRINCIPAL").alias("EmaiAtdtCsmoPpl"),
    col("NM_AUTORIZADO_LIMINAR_PRINCIPAL").alias("NmAutdLmnrPpl"),
    col("CD_CPF_AUTORIZADO_LIMINAR_PRINCIPAL").alias("CpfAutdLmnrPpl"),
    col("NR_DDD_TELEFONE_AUTORIZADO_LIMINAR_PRINCIPAL").alias("DddTelAutdLmnrPpl"),
    col("NR_TELEFONE_AUTORIZADO_LIMINAR_PRINCIPAL").alias("NrTelAutdLmnrPpl"),
    col("NR_RAMAL_TELEFONE_AUTORIZADO_LIMINAR_PRINCIPAL").alias("RmalTelAutdLmnrPpl"),
    col("DS_EMAIL_AUTORIZADO_LIMINAR_PRINCIPAL").alias("EmaiAutdLmnrPpl")
)

# COMMAND ----------

# Configuração do logger para registrar as operações e erros
logger = logging.getLogger("ACPT109")
logger.setLevel(logging.INFO)
if not logger.hasHandlers():
    ch = logging.StreamHandler()
    ch.setLevel(logging.INFO)
    formatter = logging.Formatter('%(asctime)s - %(levelname)s - %(message)s')
    ch.setFormatter(formatter)
    logger.addHandler(ch)

# Criando o DataFrame Spark e configurando os utilitários
try:
    # Aqui você pode colocar qualquer operação de criação de DataFrame, caso seja necessário
    # Exemplo de criação de DataFrame (descomente se necessário)
    # sdf = spark.createDataFrame(data)
    
    logger.info("Instanciando o XMLGeneratorUtility e PyXMLGenerator...")

    xml_util = XMLGeneratorUtility(spark)
    xml_framework = PyXMLGenerator(spark)

    # Carregando as configurações do XML
    logger.info(f"Carregando configurações da tabela {xml_util.Parameters.Tables.CONFIG.value}...")
    xml_util.load_config(xml_util.Parameters.Tables.CONFIG.value)
    logger.info(f"Configurações carregadas com sucesso da tabela {xml_util.Parameters.Tables.CONFIG.value}")

    # Lógica de criação do número do lote e sequência de remessa
    unique_batch_number = xml_util.generate_unique_batch_number()
    logger.info(f"Gerando o número do lote {unique_batch_number}...")
    file = 1
    seqrms = f"{file:05d}"
    all_batches_success = True
    processed_files_count = 0  # Inicializar a variável
    
    # Gerando o XML com os parâmetros
    logger.info(f"----Iniciando o processo de geração do XML para o arquivo {xml_util.Parameters.FilePrefix.FILE_109.value} ----")

    df_109 = df_109.limit(1)

    try:
        # A função xml_generator_process internamente converte o DataFrame para Pandas somente para este lote
        validation_success = xml_framework.xml_generator_process(
                                                                df_109,
                                                                xml_util.Parameters.FilePrefix.FILE_109.value, 
                                                                unique_batch_number, 
                                                                seqrms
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

        xml_framework.generate_bastao_xml(df_109,
                                            xml_util.Parameters.FilePrefix.FILE_109.value,
                                            unique_batch_number,
                                            seqrms)
        
        logger.info(f"✅ Arquivo bastão de lote {file:05d} processado com sucesso.")
        logger.info(f"✅ Fim do processamento arquivos XML gerados com sucesso {processed_files_count + 1}")
    else:
        logger.error(f"⚠️ Falha na validação de um ou mais lotes, quantidade de arquivos processados: {processed_files_count}")
        logger.error(f"⚠️ Processamento interrompido devido a falhas na validação. Arquivo bastão NÃO foi gerado.")
        raise

except Exception as e:
    logger.error(f"❌ Erro geral no processamento: {e}", exc_info=True)
    raise