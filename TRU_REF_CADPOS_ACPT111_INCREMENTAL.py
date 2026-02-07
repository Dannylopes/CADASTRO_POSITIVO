# Databricks notebook source
# MAGIC %md
# MAGIC > *Processo de Geração do Arquivo ACPT111 com a carga incremental do Cadastro Positivo*  
# MAGIC
# MAGIC | Camada      | Domínio     | Entidade    |
# MAGIC | ----------  | ----------  | ----------  |
# MAGIC | Serving     | CADPOS      | ACPT111     |
# MAGIC
# MAGIC
# MAGIC > *Histórico de Alterações*
# MAGIC
# MAGIC | Time      | Projeto               | Autor                                   | Data               | Descrição                                                              |
# MAGIC |-----------|-----------------------|-----------------------------------------|--------------------|------------------------------------------------------------------------|
# MAGIC | ESS       | Cadastro Positivo     | Daniel Mota Lopes                       |   14/04/2025       | Desenvolvimento inicial do notebook                                    |
# MAGIC | ESS       | Cadastro Positivo     | Daniel Mota Lopes                       |   28/04/2025       | Separação entre as cargas incremental e completa                       |
# MAGIC | ESS       | Cadastro Positivo     | Daniel Mota Lopes                       |   04/06/2025       | Adicionada regra de negócio para faturas fora do padrão mapeado        |
# MAGIC
# MAGIC ## 📄 Descrição do Arquivo ACPT111
# MAGIC
# MAGIC ### O que é?
# MAGIC
# MAGIC O ACPT111 é o arquivo de Histórico de Crédito, enviado pelas Fontes (Distribuidoras de Gás Natural) aos  Gestores de Bancos de Dados (GBDs) para formar o Cadastro Positivo. O fluxo, geralmente semanal
# MAGIC
# MAGIC ### Finalidade
# MAGIC - Sua principal utilidade é proporcionar uma ferramenta para a análise do perfil de risco dos consumidores
# MAGIC - O processamento é validado por um arquivo de retorno (ACPT112), assegurando a unicidade e a ordem das remessas
# MAGIC - Após uma carga inicial completa (últimos 13 meses), a Fonte envia apenas novos registros ou alterações, visando reduzir o volume de dados e o tráfego
# MAGIC
# MAGIC """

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

# DBTITLE 1,Carrega o notebook de geração de arquivos
# MAGIC %run ../CADASTRO_POSITIVO/XML_GENERATOR/CORE/xml_generator

# COMMAND ----------

# DBTITLE 1,Criação da Sessão Spark
spark = SparkSession.builder.appName("CadastroPositivo").getOrCreate()
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)

# COMMAND ----------

# DBTITLE 1,Configuração do logging para registrar informações do processamento
logging.basicConfig(level=logging.INFO)           # Define o nível de log para INFO
logger = logging.getLogger(__name__)              # Cria um logger nomeado para a aplicação

# COMMAND ----------

# DBTITLE 1,Tabelas do Lake utilizadas
# TABELAS DO LAKE
dm_contrato_fornecimento        = spark.table(f"{LoaderConstants.DEFAULT_CATALOG}_legacy.ref_contrato.dm_contrato_fornecimento")
ft_recebivel_cliente            = spark.table(f"{LoaderConstants.DEFAULT_CATALOG}_legacy.ref_faturamento.ft_recebivel_cliente")
dm_cliente                      = spark.table(f"{LoaderConstants.DEFAULT_CATALOG}_legacy.ref_cliente.dm_cliente")
dm_conta_contrato               = spark.table(f"{LoaderConstants.DEFAULT_CATALOG}_legacy.ref_contrato.dm_conta_contrato")
contract_attr_2                 = spark.table(f"{LoaderConstants.DEFAULT_CATALOG}_legacy.tru_sap_ccs.0uccontract_attr_2")
tb_yaccob_bloq_rel              = spark.table(f"{LoaderConstants.DEFAULT_CATALOG}_legacy.tru_sap_ccs.yaccob_bloq_rel")
tb_erdb                         = spark.table(f"{LoaderConstants.DEFAULT_CATALOG}.tru_sap_ccs.erdb")

# COMMAND ----------

# DBTITLE 1,Tabelas do CadPos
cadpos_faturas_contestadas    = CadPosTableManager.init_table(spark, CadPosTables.TB_CADPOS_ACPT113_CONTESTACOES_CONTROLE)
tb_optout                     = CadPosTableManager.init_table(spark, CadPosTables.TB_CADPOS_OPT_OUT)
tb_last_optout                = CadPosTableManager.init_table(spark, CadPosTables.TB_CADPOS_ACPT103_RAW)
df_acpt_111_hist              = CadPosTableManager.init_table(spark, CadPosTables.TB_CADPOS_ACPT111_HIST)

# COMMAND ----------

# DBTITLE 1,Relaciona clientes ativos nos últimos 13 meses
# CLIENTES ATIVOS NOS ÚLTIMOS 13 MESES

# NÃO ESTAMOS MAIS UTILIZANDO ESSE PARÂMETRO, POIS A IDEIA É TRAZER TODAS AS MOVIMENTAÇÕES
# DOS ÚLTIMOS 13 MESES, INDEPENDENTE DE O CLIENTE ESTAR ATIVO OU NÃO.
tb_clientes_ativos = (
    dm_cliente.alias("dmc")
    .join(
        ft_recebivel_cliente.alias("frc"),
        col("frc.sk_cliente") == col("dmc.sk_cliente"),
        "inner",
    )
    .filter(
        (col("frc.DT_LANCAMENTO_DOCUMENTO") >= trunc(add_months(current_date(), -12), "MONTH"))
        & col("frc.CD_DOCUMENTO_REFERENCIA").isNotNull()
        & (col("frc.vl_montante_partida") >= 0)
    )
    .select("dmc.CD_CLIENTE")
    .distinct()
)


# COMMAND ----------

# DBTITLE 1,Retorna a data de contratação da Conta Contrato
# DATA DE CONTRATAÇÃO POR CLIENTE
tb_data_contratacao = contract_attr_2.groupBy("vkonto").agg(
    min("einzdat").alias("dt_contratacao") 
)
tb_data_contratacao = tb_data_contratacao.withColumnRenamed(
    "vkonto", "cd_conta_contrato"
)

# COMMAND ----------

# display(tb_data_contratacao)

# COMMAND ----------

# DBTITLE 1,Retorna o último arquivo de Opt-Out recebido
# ÚLTIMO ARQUIVO DE OPT-OUT RECEBIDO
# OBTÉM O ÚLTIMO ARQUIVO PROCESSADO
max_dt = tb_last_optout.agg(F.max("dt_processamento").alias("max_dt")).collect()[0]["max_dt"]

# SELECIONA O NOME DO ARQUIVO
df_optout = (
    tb_last_optout.filter(F.col("dt_processamento") == max_dt)
      .select(F.lpad(F.col("NrRms").cast("string"), 9, "0").alias("NrRms")) # ESTAVA '.select(F.lpad(F.col("SeqlRms").cast("string"), 9, "0").alias("SeqlRms"))' MAS O CORRETO É NrRms
      .distinct()
)

nr_rms = df_optout.select("NrRms").first()["NrRms"]
logger.info(f"Última remessa de Opt-out recebida: {nr_rms}")

# COMMAND ----------

# DBTITLE 1,Determina o formato da remessa, baseado na existência de remessa anterior
fmt_rms = "I"
df_fmt_rms = spark.createDataFrame([Row(FmtRms=fmt_rms)])

# COMMAND ----------

# DBTITLE 1,Define a data inicial para envio dos útimos 13 meses
# DEFINE DATA PARA ÚLTIMOS 13 MESES DE ENVIO

# INÍCIO DO PERÍODO
data_inicio_periodo = spark.range(1).select(date_trunc("month", add_months(current_date(), -13)).alias("data_partida"))
data_inicio_periodo = data_inicio_periodo.first()["data_partida"]
# display(data_inicio_periodo)

# FIM DO PERÍODO
data_fim_periodo = spark.range(1).select(date_sub(current_date(), 1).alias("data_partida")).first()["data_partida"]
# display(data_fim_periodo)

# COMMAND ----------

# DBTITLE 1,'De-para' de bloqueios
# TABELA "DE-PARA" DE BLOQUEIOS
# O "DE-PARA" É BASEADO NA PLANILHA ENVIADA PELA PATRÍCIA SANTOS:
# https://comgascloud-my.sharepoint.com/:x:/g/personal/tr057755_comgas_com_br/EQHExjhOqb9IomFf86XuRC8BmbtdoOqgx_S1c7rKtfNYQw?e=8pSvj9

df_de_para_bloqueios = (
    tb_yaccob_bloq_rel.select("LOCKR")
    .dropDuplicates()
    .withColumn(
        "LOCKR_DESC",
        when(col("LOCKR") ==  "1", "Órgãos Externos")
        .when(col("LOCKR") == "2", "Bloqueio Básico")
        .when(col("LOCKR") == "3", "Análise de consumo")
        .when(col("LOCKR") == "4", "Negociação/Análise")
        .when(col("LOCKR") == "5", "Desempregado")
        .when(col("LOCKR") == "6", "Baixa de Conta")
        .when(col("LOCKR") == "7", "Coletivo")
        .when(col("LOCKR") == "8", "Parcelamento")
        .when(col("LOCKR") == "9", "Ação Judicial - Liminar")
        .when(col("LOCKR") == "A", "Ação Judicial - Cobrança Jurídica")
        .when(col("LOCKR") == "B", "Notas de Débito")
        .when(col("LOCKR") == "C", "Recuperação Judicial")
        .when(col("LOCKR") == "D", "Ordem Judicial Temporária")
        .when(col("LOCKR") == "E", "Ordem Judicial Definitiva")
        .when(col("LOCKR") == "F", "Falência")
        .when(col("LOCKR") == "G", "Bloq. judicial para cobrança – Comgás->Cliente")
        .when(col("LOCKR") == "H", "Bloq. judicial para cobrança – Cliente->Comgás")
        .when(col("LOCKR") == "I", "Bloq. jud. negativação/protesto – Comgás->Cliente")
        .when(col("LOCKR") == "J", "Bloq. jud. negativação/protesto – Cliente->Comgás")
        .when(col("LOCKR") == "K", "Bloq. judicial de corte – Comgás->Cliente")
        .when(col("LOCKR") == "L", "Bloq. judicial de corte – Cliente->Comgás")
        .when(col("LOCKR") == "M", "Reincidência Notas de corte")
        .otherwise("Desconhecido")
    )
    .withColumn(
        "LOCKR_CAT",
        when(col("LOCKR").isin("1", "2", "3", "4", "6", "8"), "C")
        .when(col("LOCKR").isin("9", "A", "D", "E", "G", "H", "I", "J", "K", "L"), "L")
        .otherwise(None)
    )
)

# COMMAND ----------

# DBTITLE 1,Faturas com bloqueios ativos
# FATURAS COM BLOQUEIOS ATIVOS
# FILTRA NA TABELA DE BLOQUEIOS, REGISTROS COM A COLUNA 'OPBEL' (USADA NA CHAVE) NULA OU VAZIA.
tb_yaccob_bloq_rel_fat = tb_yaccob_bloq_rel.filter(F.col("OPBEL").isNotNull() & (F.col("OPBEL") != ""))

# CRIA AS CHAVES PARA RELACIONAMENTO ENTRE A TABELA DE BLOQUEIOS 'YACCOB_BLOQ_REL' E A TABELA 'FT_RECEBIVEL_CLIENTE'.
tb_yaccob_bloq_rel_fat = tb_yaccob_bloq_rel_fat.withColumn(
    "YACCOB_CHAVE",
    concat(
        lpad(col("OPBEL").cast("string"), 15, "0"),
        lpad(col("OPUPW").cast("string"), 5, "0"),
        lpad(col("OPUPK").cast("string"), 5, "0"),
        lpad(col("OPUPZ").cast("string"), 5, "0")
    )
)

ft_recebivel_cliente_fat = ft_recebivel_cliente.withColumn(
    "FRC_CHAVE",
    concat(
        lpad(col("CD_RECEBIVEL_CLIENTE").cast("string"), 15, "0"),
        lpad(col("CD_ITEM_RECEBIVEL_CLIENTE").cast("string"), 5, "0"),
        lpad(col("NR_ITEM_DOCUMENTO_IMPRESSAO").cast("string"), 5, "0"),
        lpad(col("NR_SUBITEM_DOC_IMPRESSAO").cast("string"), 5, "0")
    )
)

# APENAS O ÚLTIMO STATUS DE CADA XBLNR
window_spec = Window.partitionBy("XBLNR").orderBy(col("FDATE").desc())
tb_yaccob_bloq_rel_fat = tb_yaccob_bloq_rel_fat.withColumn(
    "ROWNUM", row_number().over(window_spec)
).filter(col("ROWNUM") == 1)

tb_faturas_bloqueadas = tb_yaccob_bloq_rel_fat.join(
    df_de_para_bloqueios, ["LOCKR"], "inner"
).join(
    ft_recebivel_cliente_fat,
    col("YACCOB_CHAVE") == col("FRC_CHAVE"), "inner"
).select(
    ft_recebivel_cliente_fat["CD_DOCUMENTO_REFERENCIA"],
    ft_recebivel_cliente_fat["DT_LANCAMENTO_DOCUMENTO"],
    current_date().alias("DATA_GERACAO"),
    col("FDATE").cast("date").alias("INICIO_BLOQUEIO"),
    col("TDATE").cast("date").alias("FIM_BLOQUEIO"),
    col("LOCKR"),
    col("VKONT").alias("SK_CONTA_CONTRATO"),
    col("LOCKR_DESC"),
    col("LOCKR_CAT"),
    when(current_date().between(col("FDATE"), col("TDATE")), "ATIVO").otherwise("INATIVO").alias("STATUS_BLOQUEIO")
).filter(
    (col("FDATE") <= current_date()) &
    (col("TDATE") >= current_date()) &
    (col("CD_DOCUMENTO_REFERENCIA").isNotNull())
).distinct().cache()

tb_faturas_bloqueadas.createOrReplaceTempView("temp_faturas_bloqueadas")

# COMMAND ----------

# %sql
# select * from temp_faturas_bloqueadas
# where DT_LANCAMENTO_DOCUMENTO >= '2026-01-25'

# COMMAND ----------

# DBTITLE 1,Clientes/Contas Contrato com bloqueios ativos
# # CLIENTES/CONTRATOS COM BLOQUEIOS ATIVOS

# # FAZ O JOIN COM A TABELA DE 'DE-PARA' DE BLOQUEIOS
tb_yaccob_bloq_rel_cli = tb_yaccob_bloq_rel.join(df_de_para_bloqueios, on="LOCKR", how="inner")

# FILTRA POR REGISTROS VIGENTES E ONDE O TIPO DO BLOQUEIO É '06'.
tb_yaccob_bloq_rel_cli = tb_yaccob_bloq_rel_cli.filter(
    (col("FDATE") <= current_date()) &
    (col("TDATE") >= current_date()) &
    (col("LOTYP") == "06")
)

# JANELA PARA ROW_NUMBER POR CONTRATO.
janela = Window.partitionBy("VKONT").orderBy(col("FDATE").desc(), col("TDATE").desc())

# APLICA A ROW_NUMBER
tb_clientes_bloqueados = tb_yaccob_bloq_rel_cli.withColumn(
    "ROWNUM", row_number().over(janela)
).filter(
    (col("ROWNUM") == 1) 
).select(
    col("VKONT").alias("SK_CONTA_CONTRATO"),
    current_date().alias("DATA_GERACAO"),
    col("FDATE").alias("INICIO_BLOQUEIO"),
    col("TDATE").alias("FIM_BLOQUEIO"),
    "LOCKR",
    "LOCKR_DESC",
    "LOCKR_CAT"
).withColumn(
    "STATUS_BLOQUEIO", when(col("LOCKR").isNotNull(), "ATIVO")
).cache()

tb_clientes_bloqueados.createOrReplaceTempView("temp_clientes_bloqueados")

# COMMAND ----------

# %sql
# select * from temp_clientes_bloqueados
# where INICIO_BLOQUEIO >= '2026-01-31'

# COMMAND ----------

# DBTITLE 1,Obtém a data de referência da base, para a coluna 'DtRefBaseItno'
# from datetime import datetime, timedelta, date
# 1. OBTÉM A DATA DE REFERÊNCIA DA BASE DE CLIENTES/FATURAS (MAX DATE)
dt_ref_base = (ft_recebivel_cliente
          .agg(F.max("DT_CARGA").alias("DtRefBaseItno"))
          .collect()[0]["DtRefBaseItno"])

# 2. VALIDA QUE A DATA DE REFEÊNCIA ESTEJA DENTRO DO LIMITE DE 7 DIAS
data_limite = (datetime.now() - timedelta(days=7)).date() # VOLTAR PARA 7 
data_referencia = dt_ref_base.date() if hasattr(dt_ref_base, 'date') else dt_ref_base

if data_referencia < data_limite:
    raise ValueError(f"ERRO CRÍTICO: A data de referência ({data_referencia}) está defasada há mais de 7 dias (Limite: {data_limite}). Processamento interrompido.")

# 3. SEGUE O PROCESSO CASO A DATA ESTEJA OK
df_dt_ref_base = spark.createDataFrame([(dt_ref_base,)], ["DtRefBaseItno"])

logger.info(f"Data de referência validada: '{data_referencia}' por ser maior do que a data limite de '{data_limite}'")

# COMMAND ----------

# RECUPERA DADOS DO ÚLTIMO ARQUIVO ENVIADO NA TABELA "CADPOS_ACPT111_HIST"

max_dt_hr_geracao = df_acpt_111_hist \
  .agg(max("dt_hr_geracao_arquivo")\
  .alias("max_dt_hr_geracao"))\
  .collect()[0]["max_dt_hr_geracao"]

df_last = df_acpt_111_hist \
  .filter(col("dt_hr_geracao_arquivo") == max_dt_hr_geracao)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Dataframe Principal

# COMMAND ----------

# DBTITLE 1,Geração do dataframe principal
# == INCREMENTAL =============================================================
# DATAFRAME PRINCIPAL
df_base = ft_recebivel_cliente.select(
    "CD_DOCUMENTO_REFERENCIA",
    "SK_CLIENTE",
    "SK_CONTA_CONTRATO",
    "DT_LANCAMENTO_DOCUMENTO",
    "vl_montante_partida",
    "DT_CARGA",
    "DT_VENCIMENTO_POSTERGADO",
    "CD_MOTIVO_COMPENSACAO",
    F.when(~F.col("CD_MOTIVO_COMPENSACAO").isin("03", "05", "06"), 1).otherwise(0).alias("item_valido"),
    "CD_DOCUMENTO_SUBSTITUTO",
    "DT_PAGAMENTO_FIM",
    "DT_COMPENSACAO"
# EM 21/01/2026 COMENTADO O FILTRO DE PERÍODO PARA HOMOLOGAR O ENVIO INCREMENTAL DOS 9 CENÁRIOS
).filter(
    (col("DT_LANCAMENTO_DOCUMENTO").between(lit(data_inicio_periodo), lit(data_fim_periodo))) &
    (col("DT_CARGA") <= lit(data_fim_periodo)) &
    (col("CD_DOCUMENTO_REFERENCIA") != "") &

    # (col("CD_DOCUMENTO_REFERENCIA").rlike("^[0-9]{6}-")) &
    # (col("CD_DOCUMENTO_REFERENCIA").startswith("9000")) &   
    # FILTROS ABAIXO ADICIONADOS EM 12/2025 PARA SUPRIMIR DOCUMENTOS QUE SÃO RESIDUAIS DE FATURAS
    (~(
        # CÓDIGO DA OPERAÇÃO
        ((col("CD_OPERACAO") == "0200") | (col("CD_OPERACAO") == "0300") | (col("CD_OPERACAO") == "0605")) &
        # CÓDIGO DA SUB-OPERAÇÃO
        ((col("CD_SUBOPERACAO") == "0020") | (col("CD_SUBOPERACAO") == "0030")) &
        (
            (substring(col("CD_DOCUMENTO_REFERENCIA"), 1, 9) == "0000090") |
            (substring(col("CD_DOCUMENTO_REFERENCIA"), 1, 5) == "00005")   |
            (substring(col("CD_DOCUMENTO_REFERENCIA"), 1, 4) == "0005")    |
            # (substring(col("CD_DOCUMENTO_REFERENCIA"), 1, 4) == "CTE-")    |
            # (substring(col("CD_DOCUMENTO_REFERENCIA"), 1, 5) == "NFSE-")   |
            (substring(col("CD_DOCUMENTO_REFERENCIA"), 1, 5) == "00006")   |
            (substring(col("CD_DOCUMENTO_REFERENCIA"), 1, 5) == "00000")
        ) &
        (col("VL_MONTANTE_PARTIDA") == 0)
        )
    )
)

# IDENTIFICA FATURA/NOTA COM PELO MENOS UM ITEM VÁLIDO
df_flag_faturas_validas = df_base.groupBy("CD_DOCUMENTO_REFERENCIA").agg(
    F.max("item_valido").alias("possui_itens_validos")
)

# CONSOLIDA UMA ÚNICA DATA PARA CADA FATURA/NOTA
df_unique_data = df_base.groupBy("CD_DOCUMENTO_REFERENCIA").agg(
    F.max("sk_cliente").alias("sk_cliente"),
    F.min(F.col("sk_conta_contrato")).alias("sk_conta_contrato"), # ALTERADO DE MAX PARA MIN POR CONTA DO CÓDIGO DE OCORRÊNCIA 158
    F.max("DT_LANCAMENTO_DOCUMENTO").alias("DT_LANCAMENTO_DOCUMENTO"),
    F.max("DT_CARGA").alias("DT_CARGA"),
    F.max("dt_vencimento_postergado").alias("dt_vencimento_postergado"),
    F.max("DT_PAGAMENTO_FIM").alias("DT_PAGAMENTO_FIM"),
    F.max("dt_compensacao").alias("dt_compensacao")
)

# AVALIA STATUS E VALOR CONSOLIDADO DE CADA FATURA/NOTA
df_status_valor = df_base.alias("B") \
    .join(
        (cadpos_faturas_contestadas).alias("cont"),
        on=F.col("B.CD_DOCUMENTO_REFERENCIA") == F.col("cont.Opr_NrFat"),
        how="left"
    ) \
    .join(
        df_flag_faturas_validas.alias("V"),
        on="CD_DOCUMENTO_REFERENCIA",
        how="left"
    ) \
    .groupBy("CD_DOCUMENTO_REFERENCIA") \
    .agg(
        F.when(F.max(F.col("cont.Opr_NrFat")).isNotNull(), "C")  # Se o campo NrFat existe/está preenchido, é CONTESTADA
        .when(F.max("V.possui_itens_validos") == 0, "X")  # CANCELADA
        .when(
            F.max(
                F.when(
                    (F.col("B.CD_DOCUMENTO_SUBSTITUTO").isNotNull()) &
                    (F.col("B.CD_DOCUMENTO_SUBSTITUTO") != ""), 1
                ).otherwise(0)
            ) == 1, "N"  # NEGOCIADA
        ).when(
            F.max(
                F.when(
                    (F.col("B.DT_PAGAMENTO_FIM").isNotNull()) &
                    ((F.col("B.CD_DOCUMENTO_SUBSTITUTO").isNull()) | (F.col("B.CD_DOCUMENTO_SUBSTITUTO") == "")) &
                    ((F.col("B.CD_MOTIVO_COMPENSACAO").isNull()) | (F.col("B.CD_MOTIVO_COMPENSACAO") != "05")),
                    1
                ).otherwise(0)
            ) == 1, "F"  # FECHADA
        ).when(
            F.max(
                F.when(
                    (F.col("B.dt_compensacao").isNull()) &
                    ((F.col("B.CD_DOCUMENTO_SUBSTITUTO").isNull()) | (F.col("B.CD_DOCUMENTO_SUBSTITUTO") == "")) &
                    ((F.col("B.CD_MOTIVO_COMPENSACAO").isNull()) | (F.col("B.CD_MOTIVO_COMPENSACAO") != "05")),
                    1
                ).otherwise(0)
            ) == 1, "A"  # ABERTA
        ).otherwise("ERRO").alias("STATUS_FATURA_NOTA"),

        F.round(F.sum(
            F.when(
                (F.col("V.possui_itens_validos") == 1) &
                (F.col("B.CD_MOTIVO_COMPENSACAO").isin("03", "05", "06")),
                0
            ).otherwise(F.col("B.VL_MONTANTE_PARTIDA"))
        ), 2).alias("VALOR_MONTANTE_PARTIDA")
    )
# ======================================================================================================================
# ABAIXO CORREÇÃO DE FATURA E NDs FORA DO PADRÃO (SOLUÇÃO TZ E FRANÇOISE (SAP))
# UTILIZAMOS last_dt_lancamento_documento (ÚLTIMA DATA DE LANÇAMENTO DE DOCUMENTO POR NOTA/FATURA)

last_dt_lancamento_documento = Window.partitionBy("cd_documento_referencia_corrigido").orderBy(col("dt_lancamento_documento").desc())

df_docs_corrigidos = ft_recebivel_cliente.alias("a").join(
    tb_erdb.alias("b"),
    (
        (col("a.cd_documento_referencia").substr(1, 7) == lit("0000000")) &
        (col("CD_MOTIVO_COMPENSACAO") != lit("03")) &
        (
            (
                (col("CD_MOTIVO_COMPENSACAO").isin(['', '06', '07', '08'])) &
                (
                    (
                        (col("a.cd_documento_compensacao") == col("b.INVOPBEL")) &
                        (col("a.cd_documento_compensacao").substr(1, 3) != lit("007"))
                    )  # PARA CASOS DIFERENTE DE PARCELAMENTO
                    |
                    (
                        (col("a.cd_documento_compensacao") == col("b.INVOPBEL")) &
                        (col("a.NR_ITEM_DOCUMENTO_IMPRESSAO") == col("b.INVOPUPK"))
                    )  # PARA DEMAIS CASOS (ITENS)
                )
            )
            |
            (
                (col("CD_MOTIVO_COMPENSACAO") == lit("05")) &
                (col("a.cd_recebivel_cliente") == col("b.INVOPBEL"))
            )
        )
    ),
    how="left"
    ).join(
        ft_recebivel_cliente.select("cd_documento_referencia").distinct().alias("c"),
        (
            (col("a.cd_documento_referencia").substr(1, 7) == lit("0000000"))
            & (col("c.cd_documento_referencia").substr(1, 7) != lit("0000000"))
            & (col("a.cd_documento_referencia").substr(7,16) == col("c.cd_documento_referencia").substr(7,16))
        ),
        how="left"

    ).filter(    
    ((col("a.dt_lancamento_documento").between(lit(data_inicio_periodo), lit(data_fim_periodo))) &
    (col("a.dt_carga") <= lit(data_fim_periodo))) &
    (col("a.CD_DOCUMENTO_REFERENCIA").isNotNull()) &
    (col("b.exbel").isNotNull()) &
    (col("b.exbel") != "")
    ).select(
        col("a.cd_documento_referencia"),
        when(
            col("a.cd_documento_referencia") != col("b.exbel"),
            col("b.exbel")
        ).otherwise(col("a.cd_documento_referencia")).alias("cd_documento_referencia_corrigido"),
        col("a.DT_LANCAMENTO_DOCUMENTO"),
    ).distinct()
df_docs_corrigidos = df_docs_corrigidos.withColumn("rn", row_number().over(last_dt_lancamento_documento))
df_docs_corrigidos = df_docs_corrigidos.filter(col("rn") == 1)
df_docs_corrigidos = df_docs_corrigidos.drop("rn", "DT_LANCAMENTO_DOCUMENTO")

# =================================================================================================================
# GERAÇÃO DO DATAFRAME
df_main_first = df_unique_data.alias("U") \
    .join(
        df_status_valor.alias("S"),
        on="CD_DOCUMENTO_REFERENCIA",
        how="inner"
    ) \
    .select(
        "U.DT_CARGA",
        "U.CD_DOCUMENTO_REFERENCIA",
        "U.SK_CLIENTE",
        "U.SK_CONTA_CONTRATO",
        "U.DT_LANCAMENTO_DOCUMENTO",
        "U.dt_vencimento_postergado",
        "U.DT_PAGAMENTO_FIM",
        "U.DT_COMPENSACAO",
        "S.STATUS_FATURA_NOTA",
        "S.VALOR_MONTANTE_PARTIDA"
    )

df_main_second = (
    df_main_first.alias("frc")
    .join(
        dm_cliente.alias("dmc"),
        on= "sk_cliente",
        how= "inner"
    )
    .join(
        dm_conta_contrato.alias("dcc"),
        on="sk_conta_contrato",
        how="inner"        
    )
    # NÃO ESTAMOS MAIS USANDO ESSA CONDIÇÃO!
    # .join(
    #     tb_clientes_ativos.alias("tca"),
    #     col("dmc.cd_cliente") == col("tca.cd_cliente"),
    #     "inner",
    # )
    .join(
        tb_data_contratacao.alias("tdc"),
        on = "cd_conta_contrato",
        how = "inner"
    )
    # .join(
    #     broadcast(cadpos_faturas_contestadas).alias("cfc"),
    #     col("frc.CD_DOCUMENTO_REFERENCIA") == col("cfc.NumeroFatura"),
    #     "left",
    # )
    .join(
        broadcast(df_fmt_rms).alias("fmr"), 
        lit(1) == lit(1), 
        "left",
    )
    .join(
        broadcast(df_optout).alias("doo"), 
        lit(1) == lit(1), 
        "left",
    )
    .join(
        df_docs_corrigidos.alias("ddc"), 
        col("frc.CD_DOCUMENTO_REFERENCIA") == col("ddc.CD_DOCUMENTO_REFERENCIA_CORRIGIDO"), 
        "left",
    )
    .join(
        broadcast(tb_faturas_bloqueadas).alias("tfb"), 
        col("frc.CD_DOCUMENTO_REFERENCIA") == col("tfb.CD_DOCUMENTO_REFERENCIA"),
        "left",
    )
    .join(
        broadcast(tb_clientes_bloqueados).alias("tcb"), 
        col("frc.SK_CONTA_CONTRATO") == col("tcb.SK_CONTA_CONTRATO"), 
        "left",
    )
    .crossJoin(df_dt_ref_base.alias("dt_ref")
    )
    .filter(
        (
            ((col("frc.dt_lancamento_documento").between(lit(data_inicio_periodo), lit(data_fim_periodo))) &
            (col("frc.dt_carga") <= lit(data_fim_periodo)))
        ) &
        col("frc.CD_DOCUMENTO_REFERENCIA").isNotNull() &
        (col("frc.VALOR_MONTANTE_PARTIDA") >= 0)

        & (
            (col("dmc.NR_CPF").isNotNull() & (F.length(F.trim(col("dmc.NR_CPF"))) > 0)) |
            (col("dmc.NR_CNPJ").isNotNull() & (F.length(F.trim(col("dmc.NR_CNPJ"))) > 0))
        )
    )
    .select(
        F.lit("61856571000117").alias("CnpjIf"),
        F.lit("I").alias("CmdoRms"), # SEMPRE SERÁ 'I' (INCLUSÃO) A MENOS QUE HAJA NECESSIDADE DE EXCLUIR UMA REMESSA
        date_format(current_date(), "ddMMyyyy").alias("DtRms"),
        date_format(col("dt_ref.DtRefBaseItno"), "ddMMyyyy").alias("DtRefBaseItno"),
        # col("doo.SeqlRms").alias("NrRmsRlc"),  # ESSE CAMPO É OPCIONAL, É O NÚMERO DO ÚLTIMO ARQUIVO DE OPT-OUT UTILIZADO PARA GERAR A REMESSA.
        F.lit("I").alias("FmtRms"), # col("fmr.FmtRms").alias("FmtRms"),  # A PRIMEIRA SERÁ 'C', AS SEGUINTES SERÃO 'I', ESTE NOTEBOOK É APENAS PARA A REMESSA INCREMENTAL        
        # ======================= TIPO CLIENTE =======================
        client_type("dmc.NR_CNPJ","dmc.NR_CPF").alias("TipCli"),
        # when(
        #     (col("dmc.NR_CPF").isNotNull())
        #     & (F.length(col("dmc.NR_CPF")) == 11) # SE COMPRIMENTO DO VALOR FOR IGUAL A 11
        #     & ((col("dmc.NR_CNPJ") == "") | col("dmc.NR_CNPJ").isNull()), # SE CAMPO CNPJ FOR EM BRANCO OU NULO
        #     1, # ENTÃO TIPO 1 = PESSOA FÍSICA
        # )
        # .when(
        #     (col("dmc.NR_CNPJ").isNotNull())
        #     & (F.length(col("dmc.NR_CNPJ")) == 14) # SE COMPRIMENTO DO VALOR FOR IGUAL A 14
        #     & ((col("dmc.NR_CPF") == "") | col("dmc.NR_CPF").isNull()), # SE CAMPO CPF FOR EM BRANCO OU NULO
        #     2, # ENTÃO TIPO 2 = PESSOA JURÍDICA
        # )
        # .otherwise(3) # SENÃO TIPO 3 = CNPJ RADICAL (GRUPO DE EMPRESAS)
        # .alias("TipCli"),        
        # ============================================================
        # ================= IDENTIFICAÇÃO DO CLIENTE =================
        client_id("dmc.NR_CNPJ","dmc.NR_CPF").alias("IdfcCli"),
        # when(
        #     (col("dmc.NR_CPF").isNotNull())
        #     & (length(regexp_replace(col("dmc.NR_CPF"), "[^0-9]", "")) == 11)
        #     & (col("dmc.NR_CNPJ").isNull() | (col("dmc.NR_CNPJ") == "")),
        #     regexp_replace(col("dmc.NR_CPF"), "[^0-9]", ""),
        # )
        # .when(
        #     (col("dmc.NR_CNPJ").isNotNull())
        #     & (length(regexp_replace(col("dmc.NR_CNPJ"), "[^0-9]", "")) == 14)
        #     & (col("dmc.NR_CPF").isNull() | (col("dmc.NR_CPF") == "")),
        #     regexp_replace(col("dmc.NR_CNPJ"), "[^0-9]", ""),
        # )
        # .otherwise(lit(0)).alias("IdfcCli"),
        # ============================================================
        col("dmc.DS_NOME").alias("NmCli"),
        F.lit(3).alias("NtzRlc"),
        # ===================== COMANDO CLIENTE ======================
        # CAMPO DE COMANDO, OBRIGATÓRIO QUANDO O FORMATO DE REMESSA FOR 'I',
        # OS VALORES POSSÍVEIS SÃO: I - inclusão / A - alteração / E - exclusão
        # POR PADRÃO, NA REMESSA COMPLETA, ESSE VALOR SRÁ SEMPRE 'I' - INCLUSÃO
        F.lit("I").alias("CmdoCli"),
        # ============================================================
        col("dcc.cd_conta_contrato").alias("NrCtrt"),
        # # ======================== MODALIDADE ========================
        # when(col("frc.CD_DOCUMENTO_REFERENCIA").rlike("^[0-9]{6}-"), "G01")
        # .otherwise("G02").alias("CdMdld"),
        # when(col("frc.CD_DOCUMENTO_REFERENCIA").rlike("^[0-9]{6}-"), "G01")
        # .otherwise("G02").alias("CdMdld"),
        # # ============================================================
        date_format(col("tdc.dt_contratacao"), "ddMMyyyy").alias("DtCtrc"),
        F.lit("I").alias("CmdoOpr"), # CAMPO DE COMANDO
        # ========= IDENTIFICAÇÃO DO CLIENTE CONTRATANTE =============
        # IDENTIFICAÇÃO DO CLIENTE CONTRATANTE: ESSE CAMPO É OPCIONAL, NÃO ESTAMOS ENVIANDO CLIENTE TIPO 3 (SE TIPO 3 É OBRIGATÓRIO)
        # F.lit(None).alias("IdfcCliCtrt")
        # ============================================================
        # ====================== TIPO RESTRIÇÃO ======================
        # TIPO RESTRIÇÃO: Tipos de Restrições que um cliente ou contrato pode ter.
        # C - contestação / I - impugnação /L - liminar / F - fraude
        col("tcb.LOCKR_CAT").alias("TipRst"),
        # ============================================================
        # CNPJ CONTRATAÇÃO É UM CAMPO OPCIONAL, DEVERÁ SER ENVIADO SE POSSUIRMOS OUTROS CNPJs DE EMPRESAS SUBSIDIÁRIAS DA COMGÁS.
        # F.lit(None).alias("CnpjCtrc"),
        # ===================== NÚMERO DA FATURA =====================
        # ESSA CONDIÇÃO É NECESSÁRIA POR CONTA DOS CASOS FORA DO PADRÃO COMPETÊNCIA OU INICIANDO COM 90
        when(
            col("ddc.cd_documento_referencia") != col("ddc.cd_documento_referencia_corrigido"),
            col("ddc.cd_documento_referencia_corrigido")
        ).otherwise(
            col("frc.CD_DOCUMENTO_REFERENCIA")
        ).alias("NrFat"),
        # ============================================================
        date_format(col("frc.dt_vencimento_postergado"), "ddMMyyyy").alias("DtVnctFatSrvCnt"),
        format_string("%015d", (col("frc.VALOR_MONTANTE_PARTIDA") * 100).cast("long")).alias("VlFatSrvCnt"),
        F.lit("I").alias("CmdoFatSrvCnt"), # CAMPO DE COMANDO
        # ================= TIPO RESTRIÇÃO DA FATURA  ================
        # TIPO RESTRIÇÃO DE FATURA: Tipos de Restrições que uma Fatura pode ter.
        # C - contestação / I - impugnação /L - liminar / F - fraude
        col("tfb.LOCKR_CAT").alias("TipRstFat"),
        # ============================================================
        # date_format(col("frc.dt_lancamento_documento"), "ddMMyyyy").alias("DtAprc"),
        date_format(col("dt_ref.DtRefBaseItno"), "ddMMyyyy").alias("DtAprc"),
        # ====================== TIPO DE FATURA ======================
        when(col("NrFat").rlike("^[0-9]{6}-"), "F")
        .otherwise("N").alias("TipFat"),
        # ============================================================
        # ======================== MODALIDADE ========================
        when(col("NrFat").rlike("^[0-9]{6}-"), "G01")
        .otherwise("G02").alias("CdMdld"),
        # ============================================================
        col("frc.STATUS_FATURA_NOTA").alias("StFat"),
        # ===================== DATA DE PAGAMENTO ====================
        when(
            (F.col("frc.STATUS_FATURA_NOTA") == "F"),
            date_format(col("frc.DT_PAGAMENTO_FIM"), "ddMMyyyy")
            ).otherwise(None).alias("DtPagtoFatSrvCnt"), # ALTERADO EM 12/2025 PARA DT_PAGAMENTO_FIM
        # ============================================================
        # ===================== VALOR DO PAGAMENTO ===================
        # format_string("%015d", (col("frc.VALOR_MONTANTE_PARTIDA") * 100).cast("long")).alias("VlPgtoFatSrvCnt"),
        when(
            (F.col("frc.STATUS_FATURA_NOTA") == "F"),
            format_string("%015d", (col("frc.VALOR_MONTANTE_PARTIDA") * 100).cast("long"))
            ).otherwise(None).alias("VlPgtoFatSrvCnt"),
        # ============================================================
        current_date().alias("dt_geracao_arquivo"),
        current_timestamp().alias("dt_hr_geracao_arquivo")
    )           
)

# EXCLUI CLIENTES CUJOS DOCUMENTOS NÃO SÃO VÁLIDOS (DÍGITO VERIFICADOR INVÁLIDO)
data = df_main_second.filter(validate_doc(F.col("TipCli"), F.col("IdfcCli")) == True)

# EXCLUI CLIENTES RELACIONADOS NO OPT-OUT VIGENTE
data = data.alias("main").join(
        tb_optout.alias("opt"), 
        col("main.IdfcCli") == col("opt.IDFCCLI"), 
        "left_anti"
    )

# ADICIONA COLUNAS DE DATA E HORA DE GERAÇÃO DO ARQUIVO
data = data.withColumn("dt_geracao_arquivo", current_date())\
    .withColumn("dt_hr_geracao_arquivo", current_timestamp()) \
    .filter((F.col("DtCtrc").isNotNull()) & \
        (F.col("NmCli").isNotNull()) &
        (F.col("DtCtrc").isNotNull())
            # F.col("IdfcCli").isin('00006134874', '00345556000110', '00074383000142', '00344947000110', '00025159704', '00081893825', '00155500872', '00270350853')
            )
'''
!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!
# REMOVER OS FILTRO DE NOME CLIENTE  E DATA DE CONTRATAÇÃO AO PROMOVER PARA PRODUÇÃO
!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!
'''

# df_join = (
#     data.alias("a")
#     .join(df_last.alias("b"), on="NrFat", how="inner")
#     .select("a.*") # Seleciona todas as colunas do dataframe 'data'
# )

# display(df_join)

# COMMAND ----------

display(tb_clientes_bloqueados)

# COMMAND ----------

display(tb_faturas_bloqueadas)

# COMMAND ----------

# Define a lista de valores permitidos
valores = ["C", "I", "L", "F"]

# Aplica o filtro em ambas as colunas e exibe o resultado
data_rst = data.filter(
    col("TipRst").isin(valores) & 
    col("TipRstFat").isin(valores)
)
display(data_rst)

# COMMAND ----------

df_bloq_cli = spark.table("nie_dev.sdx_eng_dados.tb_cadpos_validacao_bloqueios_clientes")

df_bloq_doc = spark.table("nie_dev.sdx_eng_dados.tb_cadpos_validacao_bloqueios_documentos")

# COMMAND ----------

#VALIDAÇÃO DE CLIENTES BLOQUEADOS
from pyspark.sql.functions import lpad, col

df_bloqueios_clientes = data.join(
    df_bloq_cli, 
    lpad(col("NrCtrt"), 12, "0") == lpad(col("cta_contrato"), 12, "0"), 
    how="inner"
)
# display(df_bloqueios_clientes)
df_bloqueios_clientes.count()

# COMMAND ----------

df_bloqueios_clientes.select(count_distinct(col("IdfcCli"))).show()

# COMMAND ----------

display(data.limit(4))

# COMMAND ----------

df_ft_rec = spark.table("nie_dev_legacy.ref_faturamento.ft_recebivel_cliente")

df_dat_rec = data.alias("d")\
  .join(
    df_ft_rec.alias('r'),
    lpad(col("d.NrFat"), 12, "0") == lpad(col("r.CD_DOCUMENTO_REFERENCIA"), 12, "0"), 
    how="inner"
).select(
    "d.*",
    "r.CD_RECEBIVEL_CLIENTE"
    )

# display(df_dat_rec)

df_bloqueios_documentos = df_dat_rec.alias("rec")\
  .join(
    df_bloq_doc.alias("doc"), 
    lpad(col("rec.CD_RECEBIVEL_CLIENTE"), 12, "0") == lpad(col("doc.no_documento"), 12, "0"), 
    how="inner"
)
df_bloqueios_documentos.count()

# COMMAND ----------

# 1. Selecionamos 5 registros do dataframe df_joined

df_exclude = (
    df_join
    .dropDuplicates(["IdfcCli"])  
    .orderBy(F.rand())            
    .limit(5)    
)

df_exclude = df_exclude.limit(5)

df_exclude = df_exclude \
    .withColumn("CmdoCli", F.lit("E")) \
    .withColumn("CmdoOpr", F.lit("E")) \
    .withColumn("CmdoFatSrvCnt", F.lit("E")) \
    .withColumn("FmtRms", F.lit("I"))

# 3. Visualizamos o resultado
# display(df_exclude)

# COMMAND ----------

# df_join.printSchema()

# COMMAND ----------

# # CÉLULA DO MERGE, COMENTADA APENAS PARA GERAR O CENÁRAIO DE EXCLUSÃO
# # 1. Join
# df_joined = df_join.alias("curr").join(
#     df_last.alias("last"),
#     on="NrFat",
#     how="left"
# )

# # 2. Define os filtros de mudança
# # Inclui faturas novas OU faturas que tiveram alteração em campos específicos
# from pyspark.sql import functions as F

# change_condition_filter = (
#     # 1. IDENTIFICAÇÃO DE NOVO REGISTRO (INCLUSÃO)
#     (F.col("last.NrFat").isNull()) | 

#     # 2. DADOS DO CLIENTE (MUDANÇA NO CADASTRO)
#     (~F.col("curr.TipCli").eqNullSafe(F.col("last.TipCli"))) |
#     (~F.col("curr.IdfcCli").eqNullSafe(F.col("last.IdfcCli"))) |
#     (~F.col("curr.NmCli").eqNullSafe(F.col("last.NmCli"))) |
#     (~F.col("curr.NtzRlc").eqNullSafe(F.col("last.NtzRlc"))) |

#     # 3. DADOS DO CONTRATO/OPERAÇÃO
#     (~F.col("curr.NrCtrt").eqNullSafe(F.col("last.NrCtrt"))) |
#     (~F.col("curr.CdMdld").eqNullSafe(F.col("last.CdMdld"))) |
#     (~F.col("curr.DtCtrc").eqNullSafe(F.col("last.DtCtrc"))) |
#     (~F.col("curr.TipRst").eqNullSafe(F.col("last.TipRst"))) |

#     # 4. DADOS DA FATURA (A PRINCIPAL FONTE DE MUDANÇAS)
#     (~F.col("curr.DtVnctFatSrvCnt").eqNullSafe(F.col("last.DtVnctFatSrvCnt"))) |
#     (~F.col("curr.VlFatSrvCnt").eqNullSafe(F.col("last.VlFatSrvCnt"))) |
#     (~F.col("curr.StFat").eqNullSafe(F.col("last.StFat"))) |
#     (~F.col("curr.TipRstFat").eqNullSafe(F.col("last.TipRstFat"))) |
#     (~F.col("curr.TipFat").eqNullSafe(F.col("last.TipFat"))) |

#     # 5. DADOS DE PAGAMENTO (GATILHO DE LIQUIDAÇÃO)
#     (~F.col("curr.DtPagtoFatSrvCnt").eqNullSafe(F.col("last.DtPagtoFatSrvCnt"))) |
#     (~F.col("curr.VlPgtoFatSrvCnt").eqNullSafe(F.col("last.VlPgtoFatSrvCnt")))
# )

# # 3. Aplica a marcação e o filtro
# df_delta = df_joined.filter(change_condition_filter).select(
#     # --- DADOS DE IDENTIFICAÇÃO E HEADER ---
#     F.col("curr.CnpjIf"),
#     F.col("curr.CmdoRms"),  # Comando da Remessa (Geralmente 'I' no incremental)
#     F.col("curr.DtRms"),
#     F.col("curr.DtRefBaseItno"),
#     F.lit("I").alias("FmtRms"), # Força Formato Incremental
    
#     # --- DADOS DO CLIENTE ---
#     F.col("curr.TipCli"),
#     F.col("curr.IdfcCli"),
#     F.col("curr.NmCli"),
#     F.col("curr.NtzRlc"),
#     # Comando do Cliente: Se não achou a fatura no histórico, o cliente é novo no lote
#     F.when(F.col("last.NrFat").isNull(), "I")
#      .otherwise("A")
#      .alias("CmdoCli"),
    
#     # --- DADOS DO CONTRATO (OPERAÇÃO) ---
#     F.col("curr.NrCtrt"),
#     F.col("curr.CdMdld"),
#     F.col("curr.DtCtrc"),
#     F.col("curr.TipRst"),
#     # Comando da Operação: Segue a mesma lógica da fatura
#     F.when(F.col("last.NrFat").isNull(), "I")
#      .otherwise("A")
#      .alias("CmdoOpr"),
    
#     # --- DADOS DA FATURA E PAGAMENTO ---
#     F.col("curr.NrFat"),
#     F.col("curr.DtVnctFatSrvCnt"),
#     F.col("curr.VlFatSrvCnt"),
#     F.col("curr.TipRstFat"),
#     F.col("curr.DtAprc"),
#     F.col("curr.TipFat"),
#     F.col("curr.StFat"),
#     F.col("curr.DtPagtoFatSrvCnt"),
#     F.col("curr.VlPgtoFatSrvCnt"),
#     # Comando da Fatura: O principal marcador de mudança de status
#     F.when(F.col("last.NrFat").isNull(), "I")
#      .otherwise("A")
#      .alias("CmdoFatSrvCnt"),
    
#     # --- METADADOS DE PROCESSAMENTO ---
#     F.current_date().alias("dt_geracao_arquivo"),
#     F.current_timestamp().alias("dt_hr_geracao_arquivo")
# )
# # display(df_delta)

# COMMAND ----------

# df_union = df_delta.unionByName(df_data_5)

# display(df_union)

# COMMAND ----------

# APAGAR, MERGE ANTIGO
# df_joined = data.alias("curr").join(
#     df_last.alias("last"),
#     on=col("curr.NrFat") == col("last.NrFat"),
#     how="left"
# )
# df_delta = df_joined.filter(
#     (col("last.NrFat").isNull()) |
#     (~col("curr.CnpjIf").eqNullSafe(col("last.CnpjIf"))) |
#     (~col("curr.DtRms").eqNullSafe(col("last.DtRms"))) |
#     (~col("curr.DtRefBaseItno").eqNullSafe(col("last.DtRefBaseItno"))) |
#     (~col("curr.TipCli").eqNullSafe(col("last.TipCli"))) |
#     (~col("curr.IdfcCli").eqNullSafe(col("last.IdfcCli"))) |
#     (~col("curr.NmCli").eqNullSafe(col("last.NmCli"))) |
#     (~col("curr.NtzRlc").eqNullSafe(col("last.NtzRlc"))) |
#     (~col("curr.NrCtrt").eqNullSafe(col("last.NrCtrt"))) |
#     (~col("curr.CdMdld").eqNullSafe(col("last.CdMdld"))) |
#     (~col("curr.DtCtrc").eqNullSafe(col("last.DtCtrc"))) |
#     (~col("curr.TipRst").eqNullSafe(col("last.TipRst"))) |
#     (~col("curr.DtVnctFatSrvCnt").eqNullSafe(col("last.DtVnctFatSrvCnt"))) |
#     (~col("curr.VlFatSrvCnt").eqNullSafe(col("last.VlFatSrvCnt"))) |
#     (~col("curr.TipRstFat").eqNullSafe(col("last.TipRstFat"))) |
#     (~col("curr.DtAprc").eqNullSafe(col("last.DtAprc"))) |
#     (~col("curr.TipFat").eqNullSafe(col("last.TipFat"))) |
#     (~col("curr.StFat").eqNullSafe(col("last.StFat"))) |
#     (~col("curr.DtPagtoFatSrvCnt").eqNullSafe(col("last.DtPagtoFatSrvCnt"))) |
#     (~col("curr.VlPgtoFatSrvCnt").eqNullSafe(col("last.VlPgtoFatSrvCnt")))
# ).select(
#     col("curr.CnpjIf"),
#     col("curr.CmdoRms"),
#     col("curr.DtRms"),
#     col("curr.DtRefBaseItno"),
#     #col("curr.NrRmsRlc"),
#     # col("curr.FmtRms"),
#     lit("I").alias("FmtRms"),
#     col("curr.TipCli"),
#     col("curr.IdfcCli"),
#     col("curr.NmCli"),
#     col("curr.NtzRlc"),
#     when(col("last.CmdoCli").isNull(), "I").otherwise("A").alias("CmdoCli"),
#     col("curr.NrCtrt"),
#     col("curr.CdMdld"),
#     col("curr.DtCtrc"),
#     when(col("last.CmdoOpr").isNull(), "I").otherwise("A").alias("CmdoOpr"),
#     col("curr.TipRst"),
#     col("curr.NrFat"),
#     col("curr.DtVnctFatSrvCnt"),
#     col("curr.VlFatSrvCnt"),
#     when(col("last.CmdoFatSrvCnt").isNull(), "I").otherwise("A").alias("CmdoFatSrvCnt"),
#     col("curr.TipRstFat"),
#     col("curr.DtAprc"),
#     col("curr.TipFat"),
#     col("curr.StFat"),
#     col("curr.DtPagtoFatSrvCnt"),
#     col("curr.VlPgtoFatSrvCnt"),
#     current_date().alias("dt_geracao_arquivo"),
#     current_timestamp().alias("dt_hr_geracao_arquivo")
# )
# ####filtro para homologação#######
# df_delta = (
#     df_delta
#     .filter(
#         F.col("NmCli").isNotNull() &
#         (F.trim(F.col("NmCli")) != "")
#     )
#     .orderBy(F.col("IdfcCli").asc())
#     .limit(200000)
# )
# ####filtro para homologação#######

# COMMAND ----------

# APAGAR, MERGE ANTIGO
# # 1. IDENTIFICAÇÃO DAS CHAVES
# chaves_enviadas = df_last.select("NrFat")

# # 2. PEÇA A: Histórico estável (Faturas que NÃO mudaram)
# # Removemos do histórico as faturas que detectamos ter alteração hoje
# df_historico_estavel = df_last.join(df_alteracoes, on="NrFat", how="left_anti")

# # 3. PEÇA B: Alterações detectadas (Faturas que mudaram de status/valor)
# df_alteracoes_ready = df_alteracoes

# # 4. PEÇA C: Amostra de novos (30 registros inéditos)
# df_amostra_novos = data.join(chaves_enviadas, on="NrFat", how="left_anti").limit(30)

# # 5. UNIÃO DAS PEÇAS
# df_uniao = df_historico_estavel.select(*df_delta.columns) \
#     .union(df_alteracoes_ready.select(*df_delta.columns)) \
#     .union(df_amostra_novos.select(
#         "*", 
#         F.lit("I").alias("CmdoCli"), 
#         F.lit("I").alias("CmdoOpr"), 
#         F.lit("I").alias("CmdoFatSrvCnt")
#     ).select(*df_delta.columns))

# # --- AJUSTE FINAL: CHUMBANDO FmtRms COMO 'I' PARA TODOS ---
# data = df_uniao.withColumn("FmtRms", F.lit("I"))

# logger.info(f"✅ Volume final: {data.count()} registros.")
# logger.info(f"✅ Formato de Remessa (FmtRms) validado como 'I' para todos os registros.")

# COMMAND ----------

# display(data)

# COMMAND ----------

# Célula otimizada com melhorias de cache/persist, performance e lógica de batches
xml_util = XMLGeneratorUtility(spark)
xml_framework = PyXMLGenerator(spark)

xml_util.load_config(xml_util.Parameters.Tables.CONFIG.value)
logger.info(f'Configurações carregadas com sucesso da tabela {xml_util.Parameters.Tables.CONFIG.value}')

# Configuração do logger para registrar as operações e erros
logger = logging.getLogger("ACPT111")
logger.setLevel(logging.INFO)
if not logger.hasHandlers():
    ch = logging.StreamHandler() 
    ch.setLevel(logging.INFO)
    formatter = logging.Formatter('%(asctime)s - %(levelname)s - %(message)s')
    ch.setFormatter(formatter)
    logger.addHandler(ch)

# Variáveis para controle de unpersist
data_persisted = None
data_with_batch_persisted = None
client_counts_cached = None
client_total_cached = None

try:
    # --- Otimização 1: Persistência com reparticionamento ---
    # Reparticiona o DataFrame original por IdfcCli e persiste (MEMORY_AND_DISK)
    data = df_exclude.repartition("IdfcCli").persist(StorageLevel.MEMORY_AND_DISK)#-------------------------------------------------------
    data_persisted = data
    logger.info("DataFrame original reparticionado por IdfcCli e persistido em memória e disco.")

    # --- Conversão de tipos e tratamento de nulos (ajuste do código full) ---
    data = (
        data.withColumn("VlFatSrvCnt", F.col("VlFatSrvCnt").cast("string"))
            .withColumn("VlPgtoFatSrvCnt", F.col("VlPgtoFatSrvCnt").cast("string"))
    )
    logger.info("Valores monetários VlFatSrvCnt e VlPgtoFatSrvCnt convertidos para string.")

    # Obtém a configuração do arquivo para definir o max_rows e demais parâmetros
    file_config = xml_util.get_config(xml_util.Parameters.FilePrefix.FILE_111.value)
    max_rows = file_config[0]["max_rows"]

    # --- Cálculo de registros por cliente/contrato/fatura (ajuste do full) ---
    logger.info("Calculando contagem de registros por cliente (IdfcCli, NrCtrt, NrFat).")

    # Conta por combinação de cliente/contrato/fatura
    client_counts_df = (
        data.groupBy("IdfcCli", "NrCtrt", "NrFat")
            .agg(F.count("*").alias("group_count"))
            .cache()
    )
    client_counts_cached = client_counts_df

    # Soma por cliente para saber o total de linhas que ele vai gerar
    client_total_df = (
        client_counts_df.groupBy("IdfcCli")
                        .agg(F.sum("group_count").alias("client_count"))
                        .cache()
    )
    client_total_cached = client_total_df

    client_totals_list = client_total_df.orderBy("IdfcCli").collect()
    logger.info(f"Foram coletados {len(client_totals_list)} clientes distintos.")

    # --- Verificação: Se algum cliente individual exceder o limite ---
    clients_exceeding_limit = [
        (row["IdfcCli"], row["client_count"])
        for row in client_totals_list
        if row["client_count"] > max_rows
    ]

    if clients_exceeding_limit:
        error_details = ", ".join([f"{cid}={cnt}" for cid, cnt in clients_exceeding_limit])
        error_message = (
            f"Erro: {len(clients_exceeding_limit)} cliente(s) excedem "
            f"o limite máximo permitido de {max_rows} registros por arquivo: {error_details}"
        )
        logger.error(error_message)
        raise Exception(error_message)

    # --- Liberação de cache intermediário (já não precisamos mais de client_counts_df) ---
    if client_counts_cached:
        client_counts_cached.unpersist()
        client_counts_cached = None
        logger.info("Cache de client_counts_df liberado.")

    # --- Atribuição de Batch para garantir que um mesmo cliente não seja dividido ---
    client_batch_map = {}
    current_batch_clients = []
    current_count = 0
    batch_number = 1

    for row in client_totals_list:
        client_id = row["IdfcCli"]
        count = row["client_count"]

        # Se adicionando o próximo cliente o total ultrapassar o limite e já houver clientes no lote, inicia novo lote
        if current_batch_clients and (current_count + count > max_rows):
            for cid in current_batch_clients:
                client_batch_map[cid] = batch_number
            logger.info(
                f"Lote {batch_number:03d} atribuído com {len(current_batch_clients)} clientes "
                f"e {current_count} linhas."
            )
            batch_number += 1
            current_batch_clients = []
            current_count = 0

        current_batch_clients.append(client_id)
        current_count += count

    # Atribui o último lote, se houver
    if current_batch_clients:
        for cid in current_batch_clients:
            client_batch_map[cid] = batch_number
        logger.info(
            f"Lote {batch_number:03d} atribuído com {len(current_batch_clients)} clientes "
            f"e {current_count} linhas."
        )

    # Libera o total de clientes se não for mais necessário como cache em memória
    if client_total_cached:
        client_total_cached.unpersist()
        client_total_cached = None
        logger.info("Cache de client_total_df liberado.")

    # Converte o dicionário em uma lista de tuplas e cria um DataFrame com o esquema definido
    client_map_items = list(client_batch_map.items())  # [(IdfcCli, batch_number), ...]
    client_map_df = spark.createDataFrame(client_map_items, schema=["IdfcCli", "batch_number"])

    # Realiza o join com o DataFrame principal utilizando broadcast
    data_with_batch = data.join(broadcast(client_map_df), on="IdfcCli", how="left")
    # Reparticiona o DataFrame pelo novo campo "batch_number" e persiste (MEMORY_AND_DISK)
    data_with_batch = data_with_batch.repartition("batch_number").persist(StorageLevel.MEMORY_AND_DISK)
    data_with_batch_persisted = data_with_batch
    logger.info("Adicionada a coluna batch_number e DataFrame reparticionado por batch_number, com persistência aplicada.")

    # Força a materialização e libera o data original
    data_with_batch.count()
    if data_persisted:
        data_persisted.unpersist()
        data_persisted = None
        logger.info("DataFrame original (data) unpersisted após criação do data_with_batch.")

    # Obtém os números dos lotes distintos presentes no DataFrame
    distinct_batches = data_with_batch.select("batch_number").distinct().collect()
    batches_list = sorted([row["batch_number"] for row in distinct_batches if row["batch_number"] is not None])
    logger.info(f"Números de lote identificados: {batches_list}")

    # Define os parâmetros do lote a serem passados à função xml_generator_process
    # unique_batch_number = int(datetime.now().strftime("%Y%m%d"))      # ANTIGO
    unique_batch_number = xml_util.generate_unique_batch_number(prefix="ACPT111")       # NOVO

    all_batches_success = True
    processed_files_count = 0

    logger.info("▶️ Início do processamento dos arquivos XML")

    # Variável para manter referência ao último batch processado (para o bastão)
    last_batch_sdf = None

    # --- Processamento de cada lote ---
    for file in batches_list:
        logger.info(f"⏳ Iniciando o processamento do lote {file:05d}.")

        # Filtra o DataFrame para o lote atual e remove a coluna de batch
        batch_sdf = (
            data_with_batch
            .filter(F.col("batch_number") == file)
            .drop("batch_number")
            .orderBy("IdfcCli", "NrCtrt", "NrFat", "DtVnctFatSrvCnt")
        )

        # Persistência para evitar múltiplos scans neste lote
        batch_sdf = batch_sdf.persist(StorageLevel.MEMORY_AND_DISK)

        seqrms = f"{file:05d}"

        try:
            # Força materialização do lote e loga o tamanho
            batch_count = batch_sdf.count()
            logger.info(f"Lote {file:05d} contém {batch_count} registros.")

            # Chama o processo de geração do XML
            validation_success = xml_framework.xml_generator_process(
                batch_sdf,
                xml_util.Parameters.FilePrefix.FILE_111.value,
                unique_batch_number,
                seqrms
            )

            # Se a função retornar False, considera falha de validação
            if not validation_success:
                logger.error(f"⚠️ Falha na validação XSD para lote {file:05d}.")
                all_batches_success = False
                break

            logger.info(f"✅ Lote {file:05d} processado com sucesso.")
            processed_files_count += 1

            # Mantém referência ao último batch bem-sucedido para o bastão
            if last_batch_sdf is not None:
                last_batch_sdf.unpersist()
            last_batch_sdf = batch_sdf
            batch_sdf = None  # Evita unpersist no finally

        except Exception as e:
            logger.error(f"❌ Erro ao processar o lote {file:05d}: {e}", exc_info=True)
            all_batches_success = False
            break

        finally:
            # Libera o cache do lote se ele não for o último bem-sucedido
            if batch_sdf is not None:
                batch_sdf.unpersist()

    # --- Geração do arquivo bastão ---
    if all_batches_success:
        file_bastao = len(batches_list) + 1  # Próximo número sequencial
        seqrms_bastao = f"{file_bastao:05d}"

        logger.info(f"▶️ Gerando arquivo bastão com sequência {seqrms_bastao}.")

        if last_batch_sdf is None:
            logger.error("❌ Nenhum lote foi processado com sucesso, arquivo bastão não será gerado.")
            raise Exception("Nenhum lote foi processado com sucesso, arquivo bastão não será gerado")

        try:
            bastao_success = xml_framework.generate_bastao_xml(
                last_batch_sdf,
                xml_util.Parameters.FilePrefix.FILE_111.value,
                unique_batch_number,
                seqrms_bastao
            )

            if bastao_success:
                logger.info(f"✅ Arquivo bastão {seqrms_bastao} gerado com sucesso.")
                logger.info(f"✅ Processamento concluído: {processed_files_count + 1} arquivos XML gerados.")
            else:
                logger.error(f"❌ Falha na geração do arquivo bastão {seqrms_bastao}.")
                logger.error(f"⚠️ Total processado: {processed_files_count} arquivos.")
                raise Exception("Falha na validação do arquivo bastão")
        finally:
            if last_batch_sdf is not None:
                last_batch_sdf.unpersist()
                logger.info("Unpersist: last_batch_sdf (após geração do bastão)")
    else:
        logger.error(f"⚠️ Processamento interrompido. Arquivos processados: {processed_files_count}.")
        logger.error("⚠️ Arquivo bastão NÃO foi gerado devido a falhas anteriores.")

        if last_batch_sdf is not None:
            last_batch_sdf.unpersist()
            logger.info("Unpersist: last_batch_sdf (após falha)")

        raise Exception("Falha na validação de um ou mais lotes")

except Exception as e:
    logger.error(f"❌ ERRO CRÍTICO no processamento: {e}", exc_info=True)
    logger.error("⚠️ Pipeline ADF será interrompida devido à falha.")
    # Mantém o raise para sinalizar falha ao ADF
    raise

finally:
    # --- Limpeza garantida de todos os caches/persists ---
    logger.info("🧹 Iniciando limpeza de recursos (cache/persist)...")

    if data_persisted:
        try:
            data_persisted.unpersist()
            logger.info("✓ Unpersist: data original")
        except Exception as e:
            logger.warning(f"Falha ao liberar data original: {e}")

    if data_with_batch_persisted:
        try:
            data_with_batch_persisted.unpersist()
            logger.info("✓ Unpersist: data_with_batch")
        except Exception as e:
            logger.warning(f"Falha ao liberar data_with_batch: {e}")

    if client_counts_cached:
        try:
            client_counts_cached.unpersist()
            logger.info("✓ Unpersist: client_counts_df")
        except Exception as e:
            logger.warning(f"Falha ao liberar client_counts_df: {e}")

    if client_total_cached:
        try:
            client_total_cached.unpersist()
            logger.info("✓ Unpersist: client_total_df")
        except Exception as e:
            logger.warning(f"Falha ao liberar client_total_df: {e}")

    logger.info("✅ Limpeza de recursos concluída.")


# COMMAND ----------

# # # GRAVA OS DADOS ATUAIS GERADOS NO DATAFRAME NA TABELA "CADPOS_ACPT111_HIST" NO MODO APPEND.
# data.write.mode("append").saveAsTable(f"{LoaderConstants.DEFAULT_CATALOG}.{XMLGeneratorUtility.Parameters.Schemas.SCHEMA.value}.cadpos_acpt111_hist")