# Databricks notebook source
# MAGIC %md
# MAGIC > *Processo de Geração do Arquivo ACPT107 Dados Cadastrais dos Consumidores com a carga completa*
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
# MAGIC - A "carga completa" representa o primeiro envio dos dados de um cliente, ocorrendo uma única vez por cliente 
# MAGIC - O fluxo de envio ocorre eventualmente ou quando há alterações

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

# DBTITLE 1,Carrega o notebook xml_generator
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

# DBTITLE 1,Define o schem e catálogo
#schema utilizado
catalog_ambiente = LoaderConstants.DEFAULT_CATALOG
cadpos_schema = XMLGeneratorUtility.Parameters.Schemas.SCHEMA.value

# COMMAND ----------

# DBTITLE 1,Tabelas utilizadas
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

# DBTITLE 1,Funções que normalizam DDD e Telefone
# ESCOLHE O CAMPO TELEFONE
def choose_valid_phone(principal: str, secundario: str, comercial: str):
    """
    Escolhe o primeiro telefone válido entre os três.
    Validação baseada no XSD:
      - Telefone deve ter 10 ou 11 dígitos numéricos (com DDD).
      - DDD deve estar entre 11 e 99.
      - Número (sem DDD) deve estar entre 11111111 e 999999999.
    """
    
    def is_valid_phone(tel: str) -> bool:
        if not tel:
            return False

        digits = "".join(ch for ch in str(tel) if ch.isdigit())

        # Remove DDI BR (55) se presente
        if digits.startswith("55") and len(digits) > 11:
            digits = digits[2:]

        if len(digits) not in (10, 11):
            return False

        ddd = int(digits[:2])
        numero = int(digits[2:])

        if 11 <= ddd <= 99 and 11111111 <= numero <= 999999999:
            return True
        return False

    for tel in [principal, secundario, comercial]:
        if is_valid_phone(tel):
            return tel

    return None  # Nenhum telefone válido encontrado

choose_valid_phone_udf = udf(choose_valid_phone, StringType())

# NORMALIZA DDD
def normalize_ddd(tel: str):
    if not tel:
        return None

    tel = "".join(ch for ch in str(tel) if ch.isdigit())

    # REMOVE DDI DO BRASIL SE EXISTIR
    if tel.startswith("55") and len(tel) > 11:
        tel = tel[2:]

    if len(tel) >= 10:
        return tel[0:2]
    else:
        return None

normalize_ddd_udf = udf(normalize_ddd, StringType())

# NORMALIZA TELEFONE
def normalize_tel(tel: str):
    if not tel:
        return None

    tel = "".join(ch for ch in str(tel) if ch.isdigit())

    # REMOVE DDI DO BRASIL SE EXISTIR
    if tel.startswith("55") and len(tel) > 11:
        tel = tel[2:]

    # TELEFONES VÁLIDOS TÊM 10 (FIXO) OU 11 (CELULAR) DÍGITOS INCLUINDO DDD
    if len(tel) == 10:
        return tel[2:]  # últimos 8 dígitos
    elif len(tel) == 11:
        return tel[2:]  # últimos 9 dígitos
    else:
        return None

normalize_tel_udf = udf(normalize_tel, StringType())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Dataframe Principal

# COMMAND ----------

# DBTITLE 1,Dataframe principal
df_main_first = (
    max_dm_cliente.alias("dmc")
    # -- filtro: (CPF válido OU CNPJ válido) E DS_NOME preenchido
    .filter(
        (
            (
                col("dmc.NR_CPF").isNotNull() &
                (col("dmc.NR_CPF") != F.lit("ERRO_CPF"))
            )
            |
            (
                col("dmc.NR_CNPJ").isNotNull() &
                (col("dmc.NR_CNPJ") != F.lit("ERRO_CNPJ"))
            )
        )
        #-- para produção remover esse filtro
        &
        col("dmc.DS_NOME").isNotNull()
        &
        (trim(col("dmc.DS_NOME")) != F.lit(""))
        #--------------------------------------
    )
    # -- escolhe o melhor telefone base a partir das 3 colunas
    .withColumn(
        "TelefoneBase",
        choose_valid_phone_udf(
            col("dmc.CD_TELEFONE_PRINCIPAL"),
            col("dmc.CD_TELEFONE_SECUNDARIO"),
            col("dmc.CD_TELEFONE_COMERCIAL")
        )
    )
    # -- joins
    .join(
        broadcast(tb_clientes_a_enviar).alias("tca"),
        col("dmc.CD_CLIENTE") == col("tca.CD_CLIENTE"),
        "inner"
    )
    .join(
        tb_enderecos.alias("ten"),
        col("dmc.CD_CLIENTE") == col("ten.CD_CLIENTE"),
        "inner"
    )
    .join(
        tb_ads.alias("ads"),
        col("dmc.CD_CLIENTE") == col("ads.PARTNER"),
        "left"
    )
    # -- limpeza de telefone do ADS (se precisar)
    .withColumn("TEL_NUMBER_CLEAN", regexp_replace(col("ads.TEL_NUMBER"), "[^0-9]", ""))
    # -- derivação de tipo e identificador do cliente
    .withColumn("TipCli",  client_type(col("dmc.NR_CNPJ"), col("dmc.NR_CPF")))
    .withColumn("IdfcCli", client_id(col("dmc.NR_CNPJ"), col("dmc.NR_CPF")))
    # -- projeção final no layout esperado
    .select(
        F.lit("61856571000117").alias("CnpjOgm"),
        F.lit(None).cast("int").alias("NrRms"),
        F.lit(None).cast("int").alias("SeqlRms"),
        date_format(current_date(), "ddMMyyyy").alias("DtRms"),

        # ======================= TIPO CLIENTE =======================
        col("TipCli").alias("TipCli"),

        # ================= IDENTIFICAÇÃO DO CLIENTE =================
        col("IdfcCli").alias("IdfcCli"),

        # ========================= NOME/ENDEREÇO ====================
        upper(trim(col("dmc.DS_NOME"))).alias("NmCli"),
        upper(col("ten.DS_RUA")).alias("LgrEndCli"),
        col("ten.NR_ENDERECO").alias("NrEndCli"),
        col("ten.DS_EDIFICIO").alias("CmptEndCli"),
        col("ten.DS_BAIRRO").alias("BaiEndCli"),
        regexp_replace(col("ten.NR_CEP"), "[^0-9]", "").alias("CepEndCli"),
        upper(col("ten.DS_CIDADE")).alias("MunEndCli"),
        upper(col("ten.DS_UF")).alias("UfEndCli"),

        # ======================= TELEFONE ===========================
        # Normaliza DDD e número a partir do TelefoneBase
        normalize_ddd_udf(col("TelefoneBase")).alias("DddTelCli"),
        normalize_tel_udf(col("TelefoneBase")).alias("NrTelCli"),

        # ======================== E-MAIL ============================
        lower(coalesce(col("ads.SMTP_ADDR"), F.lit(""))).alias("EmaiCli"),

        # ========================= AUDITORIA ========================
        current_date().alias("dt_geracao_arquivo"),
        current_timestamp().alias("dt_hr_geracao_arquivo")
    )
)

# ======================================================================
# EXCLUI CLIENTES EM OPT-OUT (anti-join)
# ======================================================================
data = (
    df_main_first.alias("main")
    .join(
        tb_optout.alias("opt"),
        col("main.IdfcCli") == col("opt.IDFCCLI"),
        "left_anti"
    )
    .drop("CD_CLIENTE", "CD_CLIENTE_2")
)
#------somente para teste------
data = data.limit(260000)
#------somente para teste------

# COMMAND ----------

# DBTITLE 1,Grava os dados na tabel de histórico
# GRAVA OS DADOS ATUAIS GERADOS NO DATAFRAME NA TABELA "CADPOS_ACPT107_HIST" NO MODO OVERWRITE, ESSA TABELA REFLETE CLIENTES JÁ ENVIADOS
# ESSE PROCESSO PARA O ACPT107 SÓ EXISTE NO ENVIO COMPLETO
# spark.sql(f"DROP TABLE IF EXISTS {catalog_ambiente}.{cadpos_schema}.cadpos_acpt107_hist")
data.write.mode("overwrite").saveAsTable(f"{catalog_ambiente}.{cadpos_schema}.cadpos_acpt107_hist")

# COMMAND ----------

# DBTITLE 1,Criação dos arquivos
    #celula funcionando e testada, atual e funcional
# data = spark.table("nie_dev.sdx_eng_dados.cadpos_acpt107_delta")

    xml_util = XMLGeneratorUtility(spark)
    xml_framework = PyXMLGenerator(spark)
    # prefix = 'FILE_107'

    xml_util.load_config(xml_util.Parameters.Tables.CONFIG.value)
    logger.info(f'Configurações carregadas com sucesso da tabela {xml_util.Parameters.Tables.CONFIG.value}')

    # Configuração do logger para registrar as operações e erros
    logger = logging.getLogger("ACPT107 ")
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
        data = data.repartition("IdfcCli").persist(StorageLevel.MEMORY_AND_DISK)
        logger.info("DataFrame original reparticionado por IdfcCli e persistido em memória e disco.")

        # Obtém a configuração do arquivo para definir o max_rows e demais parâmetros
        file_config = xml_util.get_config(xml_util.Parameters.FilePrefix.FILE_107.value)
        # Loga cada parâmetro da tabela de configuração
        # logger.info("----Inicio das configurações do arquivo ACPT107----")
        # for config in file_config:
        #     for key, value in config.items():
        #         logger.info(f"{key}: {value}")
        # logger.info("----Fim das configurações do arquivo ACPT107----")

        max_rows = file_config[0]["max_rows"]
        
        #---------------usar para teste------------
        #max_rows = int(100000)
        #---------------usar para teste------------

        # --- Cálculo do total de registros por cliente ---
        logger.info("Calculando contagem de registros por cliente (IdfcCli).")
        client_counts_df = data.groupBy("IdfcCli").agg(F.count("*").alias("client_count")).cache()
        client_counts_list = client_counts_df.orderBy("IdfcCli").collect()
        client_counts_df.unpersist()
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
                                                                            xml_util.Parameters.FilePrefix.FILE_107.value, 
                                                                            unique_batch_number, 
                                                                            seqrms)
                    
                    if not validation_success:
                        logger.error(f"⚠️ Falha na validação XSD ou nome de arquivo inválido, lote: {file:05d}.")
                        all_batches_success = False
                        break  # Sai do laço imediatamente
                    else:        
                        logger.info(f"✅ Lote {file:05d} processado com sucesso.")
                        processed_files_count += 1

            except Exception as e:
                logger.error(f"❌ Erro ao processar o lote {file:05d}: {e}", exc_info=True)
                all_batches_success = False
                break 

        if all_batches_success:
    
            file += 1
            seqrms = f"{file:05d}"

            # CAPTURA O RESULTADO DA GERAÇÃO DO BASTÃO
            bastao_success = xml_framework.generate_bastao_xml(
                batch_sdf,
                xml_util.Parameters.FilePrefix.FILE_107.value,
                unique_batch_number,
                seqrms
            )
            
            # VERIFICA SE O BASTÃO FOI GERADO COM SUCESSO
            if bastao_success:
                logger.info(f"✅ Arquivo bastão de lote {file:05d} processado com sucesso.")
                logger.info(f"✅ Fim do processamento: {processed_files_count + 1} arquivos XML gerados com sucesso")
            else:
                logger.error(f"❌ Falha na geração do arquivo bastão de lote {file:05d}")
                logger.error(f"⚠️ Processamento interrompido. Total de arquivos processados: {processed_files_count}")
                raise Exception("Falha na validação do arquivo bastão")
        else:
            logger.error(f"❌ Falha na validação de um ou mais lotes, quantidade de arquivos processados: {processed_files_count}")
            logger.error(f"⚠️ Processamento interrompido devido a falhas na validação. Arquivo bastão NÃO foi gerado.")
            raise Exception("Falha na validação de um ou mais lotes")
        
    except Exception as e:
        logger.error(f"Erro geral no processamento: {e}", exc_info=True)
        raise
    finally:
        batch_sdf.unpersist()
        data_with_batch.unpersist()
        

# COMMAND ----------

# MAGIC %sql
# MAGIC --select * from nie_dev.sdx_eng_dados.cadpos_parametros_configuracao;
# MAGIC --update nie_dev.sdx_eng_dados.cadpos_parametros_configuracao set QT_MAX_ROWS = 130000 where SG_FILE_PREFIX = 'ACPT107';

# COMMAND ----------

# MAGIC %md
# MAGIC ## OBSERVAÇÕES
# MAGIC
# MAGIC 1. Após a geração dos arquivos, é necessário gravar o envio na Tabela '**cadpos_controle_remessa**'.