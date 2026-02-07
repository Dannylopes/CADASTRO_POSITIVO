# Databricks notebook source
# MAGIC %md
# MAGIC > *Processo de Geração do Arquivo ACPT107 com a carga Incremental (delta)*
# MAGIC
# MAGIC | Camada      | Domínio     | Entidade    |
# MAGIC | ----------  | ----------  | ----------  |
# MAGIC | Serving     | CADPOS      | ACPT107     |
# MAGIC
# MAGIC > *Histórico de Alterações*
# MAGIC
# MAGIC | Time      | Projeto               | Autor                                   | Data               | Descrição                                                              |
# MAGIC |-----------|-----------------------|-----------------------------------------|--------------------|------------------------------------------------------------------------|
# MAGIC | ESS       | Cadastro Positivo     | Daniel Mota Lopes                       |   09/05/2025       | Desenvolvimento inicial do notebook                                    |
# MAGIC | ESS       | Cadastro Positivo     | xxx xxx xxxx                            |   xx/xx/xx         | xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx                                |
# MAGIC
# MAGIC ## 📄 Descrição do Arquivo ACPT107
# MAGIC
# MAGIC ### O que é?
# MAGIC
# MAGIC O ACPT107 é o arquivo de Dados Cadastrais dos Consumidores, enviado pelas Fontes (Distribuidoras de Gás Natural) aos GBDs
# MAGIC
# MAGIC ### Finalidade
# MAGIC
# MAGIC - Sua utilidade é permitir aos GBDs comunicar a abertura do Cadastro Positivo ou atualizar informações existentes
# MAGIC - O fluxo de envio ocorre eventualmente ou quando há alterações

# COMMAND ----------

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

# DBTITLE 1,Criação da Sessão Spark
spark = SparkSession.builder.appName("CadastroPositivo").getOrCreate()

# COMMAND ----------

# DBTITLE 1,Limpa o cache
spark.catalog.clearCache()

# COMMAND ----------

# DBTITLE 1,Configuração do logging para registrar informações do processamento
logging.basicConfig(level=logging.INFO)           # Define o nível de log para INFO
logger = logging.getLogger(__name__)              # Cria um logger nomeado para a aplicação

# COMMAND ----------

#schema utilizado
catalog_ambiente = LoaderConstants.DEFAULT_CATALOG
cadpos_schema = XMLGeneratorUtility.Parameters.Schemas.SCHEMA.value

# COMMAND ----------

# TABELAS UTILIZADAS
# ft_recebivel_cliente            = spark.table("nie_dev_legacy.ref_faturamento.ft_recebivel_cliente")
cadpos_controle_remessa         = spark.table(f"{catalog_ambiente}.{cadpos_schema}.cadpos_controle_remessa")
dm_cliente                      = spark.table(f"{catalog_ambiente}_legacy.ref_cliente.dm_cliente")
dm_contrato_fornecimento        = spark.table(f"{catalog_ambiente}_legacy.ref_contrato.dm_contrato_fornecimento")
tb_ads                          = spark.table(f"{catalog_ambiente}_legacy.tru_sap_ccs.0bp_def_address_attr")
tb_optout                       = spark.table(f"{catalog_ambiente}.{cadpos_schema}.cadpos_opt_out")
tb_historico                    = spark.table(f"{catalog_ambiente}.{cadpos_schema}.cadpos_acpt111_hist")
tb_local_consumo                = spark.table(f"{catalog_ambiente}_legacy.ref_localizacao.dm_local_consumo ")
tb_endereco_instalacao          = spark.table(f"{catalog_ambiente}_legacy.ref_localizacao.dm_endereco_instalacao")

tb_last_optout                  = spark.table(f"{LoaderConstants.DEFAULT_CATALOG}.{XMLGeneratorUtility.Parameters.Schemas.SCHEMA.value}.cadpos_acpt103_last")

# COMMAND ----------

# DBTITLE 1,Retorna apenas o maior código de cliente por identificador
# MAX CD_CLIENTE: RETORNA APENAS O MAIOR CÓDIGO DE CLIENTE POR IDENTIFICADOR, 
# NECESSÁRIO PARA EVITAR DUPLICIDADES
max_dm_cliente_a = (
    dm_cliente.alias("dmc")
    .withColumn("IdfcCli", client_id(col("dmc.NR_CNPJ"), col("dmc.NR_CPF")))
    .select(col("IdfcCli"), col("dmc.CD_CLIENTE"))
    .groupBy("IdfcCli")
    .agg(F.max("CD_CLIENTE").alias("CD_CLIENTE"))  # AGG ADICIONADO PARA EVITAR DUPLICIDADES
)

max_dm_cliente = (
    max_dm_cliente_a.alias("max")
    .join(
        dm_cliente.alias("dmc2"),
        col("max.CD_CLIENTE") == col("dmc2.CD_CLIENTE"),
        "inner",
    )
    .select(col("max.IdfcCli"), col("dmc2.*"))
)

# COMMAND ----------

# DBTITLE 1,Retorna os códigos de clientes a serem enviados
# (1) CLIENTES COM CONTAS CONTRATO ATIVAS E (2) CLIENTES ENVIADOS ANTERIORMENTE

# ================== (1) RETORNA CLIENTES COM CONTAS CONTRATOS ATIVAS ==================
# NECESSÁRIO PARA ENVIAR DADOS DE CLIENTES MESMO QUE NÃO ESTEJAM NO ACPT111 ANTERIOR
tb_contratos_ativos = (
    dm_contrato_fornecimento.alias("dcf")
    .join(
        max_dm_cliente.alias("max"), col("dcf.CD_CLIENTE") == col("max.CD_CLIENTE"), "inner"
    )
    .filter(
        (col("dcf.DT_SOLICITACAO_DESLIGAMENTO") == '9999-12-31T00:00:00.000+00:00')
    )
    .select(
        col("dcf.CD_CLIENTE")
    ).distinct()
)

# ================== (2) RETORNA OS CÓDIGOS DOS CLIENTES JÁ ENVIADOS NO ACPT111 ==================
tb_historico_acpt111 = (
    tb_historico.alias("his").select("IdfcCli").distinct()
    # JOIN NECESSÁRIO, POIS NO ACPT111 NÃO HÁ A COLUNA CD_CLIENTE.
    .join(
        max_dm_cliente.alias("max"), col("max.IdfcCli") == col("his.IdfcCli"), "inner"
    )
    .select(
        col("max.CD_CLIENTE")
    ).distinct()
)

# UNION ENTRE A RELAÇÃO DE CLIENTES ATIVOS E OS ENVIADOS NO ACPT111
tb_clientes_a_enviar = (
    tb_contratos_ativos.select("CD_CLIENTE")
    .union(tb_historico_acpt111.select("CD_CLIENTE"))
    .distinct()
)

# display(tb_clientes_a_enviar)

# COMMAND ----------

# ÚLTIMO ARQUIVO DE OPT-OUT RECEBIDO
df_optout = tb_last_optout.select(col("max_nr_rms")).withColumnRenamed("max_nr_rms", "NrRms")
# display(df_optout)

# COMMAND ----------

# DBTITLE 1,Retorna os 3 últimos endereços por cliente
tb_joins = (
    dm_contrato_fornecimento.alias("dcf")
    .join(
        tb_local_consumo.alias("tlc"), col("dcf.CD_LOCAL_CONSUMO") == col("tlc.CD_LOCAL_CONSUMO"), "inner"
    )
    .join(
        tb_endereco_instalacao.alias("tei"), col("tlc.CD_ENDERECO") == col("tei.CD_ENDERECO"), "inner"
    )
    .join(
        tb_clientes_a_enviar.alias("tca"), col("dcf.CD_CLIENTE") == col("tca.CD_CLIENTE"), "inner"
    )
).select(
        col("tei.*"),
        col("dcf.CD_CLIENTE"),
        col("dcf.DT_SOLICITACAO_LIGACAO")
    )
    
# JANELA PARTICIONADA POR CLIENTE, ORDENADA POR DATA DE LIGAÇÃO DECRESCENTE
window_cliente = Window.partitionBy("dcf.CD_CLIENTE").orderBy(col("dcf.DT_SOLICITACAO_LIGACAO").desc())

# APLICA ROW_NUMBER E FILTRA OS TOP 3 POR CLIENTE
tb_enderecos = (
    tb_joins
    .withColumn("prioridade_envio", row_number().over(window_cliente))
    .filter(col("prioridade_envio") <= 3)
    .drop(col("dcf.DT_SOLICITACAO_LIGACAO"))
)
# SELECIONA COLUNAS
tb_enderecos = tb_enderecos.drop(col("prioridade_envio")).distinct()


# COMMAND ----------

# DBTITLE 1,Funções que normalizam DDD e Telefone
# NORMALIZA DDD
def normalize_ddd(tel: str):
    if not tel:
        return None
    tel = "".join(ch for ch in str(tel) if ch.isdigit()) 

    if len(tel) >= 12:
        return tel[2:4] 
    elif len(tel) == 10 or len(tel) == 11:
        return tel[0:2]
    else:
        return None

normalize_ddd_udf = udf(normalize_ddd, StringType())

# NORMALIZA TELEFONE
def normalize_tel(tel: str):
    if not tel:
        return None
    tel = str(tel)
    tel = "".join(ch for ch in tel if ch.isdigit())

    if len(tel) < 10 or len(tel) > 11:
        return None
    return tel
normalize_tel_udf = udf(normalize_tel, StringType())

# COMMAND ----------

# display(tb_enderecos)

display(tb_optout.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Dataframe Principal

# COMMAND ----------

# DBTITLE 1,Dataframe principal
df_main_first = (
    max_dm_cliente.alias("dmc")
    .filter(
    ((col("dmc.NR_CPF").isNotNull())    & (col("dmc.NR_CPF") != "ERRO_CPF")) |    
    ((col("dmc.NR_CNPJ").isNotNull())   &
     (col("dmc.NR_CNPJ") != "ERRO_CNPJ"))
    )
    .join(
        broadcast(tb_clientes_a_enviar).alias("tca"), col("dmc.CD_CLIENTE") == col("tca.CD_CLIENTE"), "inner"
    )
    .join(
        tb_enderecos.alias("ten"), col("dmc.CD_CLIENTE") == col("ten.CD_CLIENTE"), "inner"
    )
    .join(
        tb_ads.alias("ads"), col("dmc.CD_CLIENTE") == col("ads.PARTNER"), "left"
    )
    .withColumn(
        "TEL_NUMBER_CLEAN", regexp_replace(col("ads.TEL_NUMBER"), "[^0-9]", ""))
    .withColumn(
            "TipCli",
            client_type(col("dmc.NR_CNPJ"), col("dmc.NR_CPF"))
    )
    .withColumn(
            "IdfcCli",
            client_id(col("dmc.NR_CNPJ"), col("dmc.NR_CPF"))
    )    
    .select(
        F.lit("61856571001350").alias("CnpjOgm"),
        F.lit(None).cast("int").alias("NrRms"),
        F.lit(None).cast("int").alias("SeqlRms"),
        date_format(current_date(), "ddMMyyyy").alias("DtRms"),
        # ======================= TIPO CLIENTE =======================
        col("TipCli").alias("TipCli"),
        # ================= IDENTIFICAÇÃO DO CLIENTE =================
        col("IdfcCli").alias("IdfcCli"),
        # ============================================================
        upper(col("dmc.DS_NOME")).alias("NmCli"),
        upper(col("ten.DS_RUA")).alias("LgrEndCli"),
        col("ten.NR_ENDERECO").alias("NrEndCli"),
        col("ten.DS_EDIFICIO").alias("CmptEndCli"),
        col("ten.DS_BAIRRO").alias("BaiEndCli"),
        regexp_replace(col("ten.NR_CEP"), "[^0-9]", "").alias("CepEndCli"),
        upper(col("ten.DS_CIDADE")).alias("MunEndCli"),
        upper(col("ten.DS_UF")).alias("UfEndCli"),
        # ======================= NORMALIZA DDD ======================
        normalize_ddd_udf(col("TEL_NUMBER_CLEAN")).alias("DddTelCli"),
        # ==================== NORMALIZA TELEFONE ====================
        normalize_tel_udf(col("TEL_NUMBER_CLEAN")).alias("NrTelCli"), 
        # ============================================================       
        lower(coalesce(col("ads.SMTP_ADDR"), F.lit(""))).alias("EmaiCli"),
        current_date().alias("dt_geracao_arquivo"),
        current_timestamp().alias("dt_hr_geracao_arquivo")
    )
)

# EXCLUI CLIENTES RELACIONADOS NO OPT-OUT VIGENTE
df_main = df_main_first.alias("main").join(
        tb_optout.alias("opt"), col("main.IdfcCli") == col("opt.IDFCCLI"), 
        "left_anti").drop("CD_CLIENTE", "CD_CLIENTE_2")
# display(df_main)

# COMMAND ----------

# DBTITLE 1,Cria a hash e df com o 'Delta'
# RECUPERA OS DADOS JÁ ENVIADOS PARA OS BUREAUS NA TABELA DE HISTÓRICO DO ACPT107
df_tb_hist_107 = spark.table(f"{catalog_ambiente}.{cadpos_schema}.cadpos_acpt107_hist")

df_tb_curr = df_main.withColumn(
    "hash_endereco",
    md5(
        concat_ws("|",
            coalesce(df_main["IdfcCli"], lit("")),
            coalesce(df_main["NmCli"], lit("")),
            coalesce(df_main["LgrEndCli"], lit("")),
            coalesce(df_main["NrEndCli"], lit("")),
            coalesce(df_main["CmptEndCli"], lit("")),
            coalesce(df_main["BaiEndCli"], lit("")),
            coalesce(df_main["CepEndCli"], lit("")),
            coalesce(df_main["MunEndCli"], lit("")),
            coalesce(df_main["UfEndCli"], lit("")),
            coalesce(df_main["DddTelCli"], lit("")),
            coalesce(df_main["NrTelCli"], lit("")),
            coalesce(df_main["EmaiCli"], lit(""))
        )
    )
)

df_tb_hist_107 = df_tb_hist_107.withColumn(    
    "hash_endereco",
    md5(
        concat_ws("|",
            coalesce(df_tb_hist_107["IdfcCli"], lit("")),
            coalesce(df_tb_hist_107["NmCli"], lit("")),
            coalesce(df_tb_hist_107["LgrEndCli"], lit("")),
            coalesce(df_tb_hist_107["NrEndCli"], lit("")),
            coalesce(df_tb_hist_107["CmptEndCli"], lit("")),
            coalesce(df_tb_hist_107["BaiEndCli"], lit("")),
            coalesce(df_tb_hist_107["CepEndCli"], lit("")),
            coalesce(df_tb_hist_107["MunEndCli"], lit("")),
            coalesce(df_tb_hist_107["UfEndCli"], lit("")),
            coalesce(df_tb_hist_107["DddTelCli"], lit("")),
            coalesce(df_tb_hist_107["NrTelCli"], lit("")),
            coalesce(df_tb_hist_107["EmaiCli"], lit(""))
        )
    )
)               
hist_hashes = df_tb_hist_107.select("hash_endereco").distinct()

df_main_joined = df_tb_curr.join(
    hist_hashes,
    on="hash_endereco",
    how="left_anti"
).drop("hash_endereco").distinct()


# COMMAND ----------

# DBTITLE 1,Grava o 'Delta' na tabela 'cadpos_acpt107_delta'
# GRAVA OS DADOS NA TABELA 'DELTA' PARA SER ENVIADO PELO PROCESSO INCREMENTAL
spark.sql("DROP TABLE IF EXISTS nie_dev.sdx_eng_dados.cadpos_acpt107_delta")
df_main_joined.write.mode("overwrite").saveAsTable(f"{catalog_ambiente}.{cadpos_schema}.cadpos_acpt107_delta")

# COMMAND ----------

#celula funcionando e testada, atual e funcional

data = spark.table(f"{catalog_ambiente}.{cadpos_schema}.cadpos_acpt107_delta")

xml_util = XMLGeneratorUtility(spark)
xml_framework = PyXMLGenerator(spark)
# prefix = 'FILE_107'

xml_util.load_config(xml_util.Parameters.Tables.CONFIG_CRYPTO.value)
logger.info(f'Configurações carregadas com sucesso da tabela {xml_util.Parameters.Tables.CONFIG_CRYPTO.value}')

# Configuração do logger para registrar as operações e erros
logger = logging.getLogger("BatchProcessing ACPT107 ")
logger.setLevel(logging.INFO)
if not logger.hasHandlers():
    ch = logging.StreamHandler()
    ch.setLevel(logging.INFO)
    formatter = logging.Formatter('%(asctime)s - %(levelname)s - %(message)s')
    ch.setFormatter(formatter)
    logger.addHandler(ch)

try:
    # --- Otimização 1: Persistência e Repartition ---
    # Reparticiona o DataFrame original por IdfcCli para otimizar operações e persiste (MEMORY_AND_DISK)
    data.repartition("IdfcCli").persist(StorageLevel.MEMORY_AND_DISK)
    logger.info("DataFrame original reparticionado por IdfcCli e persistido em memória e disco.")

    # Obtém a configuração do arquivo para definir o max_rows e demais parâmetros
    file_config = xml_util.get_config(xml_util.Parameters.FilePrefix.FILE_107.value)
    # Loga cada parâmetro da tabela de configuração
    logger.info("----Inicio das configurações do arquivo ACPT107----")
    for config in file_config:
        for key, value in config.items():
            logger.info(f"{key}: {value}")
    logger.info("----Fim das configurações do arquivo ACPT107----")

    max_rows = file_config[0]["max_rows"]

    # --- Cálculo do total de registros por cliente ---
    logger.info("Calculando contagem de registros por cliente (IdfcCli).")
    client_counts_df = data.groupBy("IdfcCli").agg(F.count("*").alias("client_count")).cache()
    client_counts_list = client_counts_df.orderBy("IdfcCli").collect()
    logger.info(f"Foram coletados {len(client_counts_list)} clientes distintos.")

    # --- Verificação: Se algum cliente individual exceder o limite ---
    for row in client_counts_list:
        client_id = row["IdfcCli"]
        count = row["client_count"]
        if count > max_rows:
            error_message = (f"Erro: Cliente {client_id} possui {count} registros, "
                            f"excedendo o limite máximo permitido de {max_rows} registros por arquivo.")
            logger.error(error_message)
            raise Exception(error_message)

    # --- Atribuição de Batch para garantir que um mesmo cliente não seja dividido ---
    client_batch_map = {}
    current_batch_clients = []
    current_count = 0
    batch_number = 1

    for row in client_counts_list:
        client_id = row["IdfcCli"]
        count = row["client_count"]
        # Se adicionando o próximo cliente o total ultrapassar o limite e já houver clientes no lote, inicia novo lote
        if current_batch_clients and (current_count + count > max_rows):
            for cid in current_batch_clients:
                client_batch_map[cid] = batch_number
            logger.info(f"Lote {batch_number:03d} atribuído com {len(current_batch_clients)} clientes e {current_count} linhas.")
            batch_number += 1
            current_batch_clients = []
            current_count = 0
        current_batch_clients.append(client_id)
        current_count += count

    # Atribui o último lote, se houver
    if current_batch_clients:
        for cid in current_batch_clients:
            client_batch_map[cid] = batch_number
        logger.info(f"Lote {batch_number:03d} atribuído com {len(current_batch_clients)} clientes e {current_count} linhas.")

    # Converte o dicionário em uma lista de tuplas e cria um DataFrame com o esquema definido
    client_map_items = list(client_batch_map.items())  # [(IdfcCli, batch_number), ...]
    client_map_df = spark.createDataFrame(client_map_items, schema=["IdfcCli", "batch_number"])

    # Realiza o join com o DataFrame principal utilizando broadcast
    data_with_batch = data.join(broadcast(client_map_df), on="IdfcCli", how="left")
    # Reparticiona o DataFrame pelo novo campo "batch_number" e persiste
    data_with_batch = data_with_batch.repartition("batch_number").persist()
    logger.info("Adicionada a coluna batch_number e DataFrame reparticionado por batch_number, com persistência aplicada.")

    # Obtém os números dos lotes distintos presentes no DataFrame
    distinct_batches = data_with_batch.select("batch_number").distinct().collect()
    batches_list = sorted([row["batch_number"] for row in distinct_batches if row["batch_number"] is not None])
    logger.info(f"Números de lote identificados: {batches_list}")

    # Define os parâmetros do lote a serem passados à função xml_generator_process
    unique_batch_number = int(datetime.now().strftime("%Y%m%d")) 

    #Variável para controlar se TODOS os lotes foram processados com sucesso
        all_batches_success = True
        processed_files_count = 0

        # --- Processamento de cada lote ---
        logger.info("----inicio do processamento dos arquivos XML----")
        for file in batches_list:

            logger.info(f"Iniciando o processamento do lote {file:05d}.")
            # Filtra o DataFrame para o lote atual e remove a coluna de batch
            batch_sdf = data_with_batch.filter(F.col("batch_number") == file).drop("batch_number")
            batch_sdf = batch_sdf.persist()  # Persistência para evitar múltiplos scans neste lote

            seqrms = f"{file:05d}"

            try:
                # A função xml_generator_process internamente converte o DataFrame para Pandas somente para este lote
                validation_success = xml_framework.xml_generator_process(batch_sdf,
                                                                        xml_util.Parameters.FilePrefix.FILE_111.value, 
                                                                        unique_batch_number, 
                                                                        seqrms)

                if not validation_success:
                    logger.error(f"⚠️ Falha na validação XSD ou nome de arquivo inválido, lote: {file:05d}.")
                    all_batches_success = False
                    break  
                else:        
                    logger.info(f"✅ Lote {file:05d} processado com sucesso.")
                    processed_files_count += 1

            except Exception as e:
                logger.error(f"❌ Erro ao processar o lote {file:05d}: {e}", exc_info=True)
                all_batches_success = False
                break 
            finally:
                # Libera o cache do lote para otimizar a memória
                batch_sdf.unpersist()

        # Só gera o bastão se TODOS os lotes foram processados com sucesso
        if all_batches_success:
            
            file += 1
            seqrms = f"{file:05d}"

            xml_framework.generate_bastao_xml(batch_sdf,
                                            xml_util.Parameters.FilePrefix.FILE_111.value,
                                            unique_batch_number,
                                            seqrms
            )
            logger.info(f"✅ Arquivo bastão de lote {file:05d} processado com sucesso.")
            logger.info(f"✅ Fim do processamento arquivos XML gerados com sucesso {processed_files_count + 1}")
        else:
            logger.error(f"⚠️ Falha na validação de um ou mais lotes, quantidade de arquivos processados: {processed_files_count}")
            logger.error(f"⚠️ Processamento interrompido devido a falhas na validação. Arquivo bastão NÃO foi gerado.")
        
    except Exception as e:
        logger.error(f"Erro geral no processamento: {e}", exc_info=True)
        dbutils.notebook.exit(json.dumps({"erro": str(e)}))

# COMMAND ----------

# RECUPERA AS TABELAS
df_tb_hist_107 = spark.table(f"{catalog_ambiente}.{cadpos_schema}.cadpos_acpt107_hist")
df_delta = spark.table(f"{catalog_ambiente}.{cadpos_schema}.cadpos_acpt107_delta")

merge_condition = """
    hist.IdfcCli    = delta.IdfcCli AND
    hist.NmCli      = delta.NmCli AND
    hist.LgrEndCli  = delta.LgrEndCli AND
    hist.NrEndCli   = delta.NrEndCli AND
    hist.CmptEndCli = delta.CmptEndCli AND
    hist.BaiEndCli  = delta.BaiEndCli AND
    hist.CepEndCli  = delta.CepEndCli AND
    hist.MunEndCli  = delta.MunEndCli AND
    hist.UfEndCli   = delta.UfEndCli AND
    hist.DddTelCli  = delta.DddTelCli AND
    hist.NrTelCli   = delta.NrTelCli AND
    hist.EmaiCli    = delta.EmaiCli
"""

# INSTANCIA A DELTA TABLE PARA A TABELA DE HISTÓRICO
delta_table = DeltaTable.forName(spark, f"{catalog_ambiente}.{cadpos_schema}.cadpos_acpt107_hist")

delta_table.alias("hist") \
  .merge(
    df_delta.alias("delta"),
    merge_condition
  ) \
  .whenNotMatchedInsertAll() \
  .execute()

# COMMAND ----------

# DBTITLE 1,Apaga a tabela 'cadpos_acpt107_delta'
spark.sql("DROP TABLE IF EXISTS nie_dev.sdx_eng_dados.cadpos_acpt107_delta")

# COMMAND ----------

# MAGIC %md
# MAGIC ## OBSERVAÇÕES
# MAGIC
# MAGIC 1. Após a geração dos arquivos, é necessário gravar o envio na Tabela '**cadpos_controle_remessa**'.