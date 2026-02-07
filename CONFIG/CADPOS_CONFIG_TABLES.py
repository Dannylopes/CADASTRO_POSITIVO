# Databricks notebook source
# %run ../../CADASTRO_POSITIVO/XML_GENERATOR/UTILITY/xml_generator_config

# COMMAND ----------

# MAGIC %run /Repos/NIE/NIE_DATABRICKS/15-LOADER/LIB/loader_constants

# COMMAND ----------

# %run ../../CADASTRO_POSITIVO/XML_GENERATOR/UTILITY/xml_generator_utility

# COMMAND ----------

class CadPosTables:
    '''Centraliza todos os schemas das tabelas do Projeto'''
    
    # SCHEMA DA TABELA DE CONTESTAÇÕES (ACPT113)
    TB_CADPOS_ACPT113_CONTESTACOES_CONTROLE = {
        "name": "tb_cadpos_acpt113_contestacoes_controle",
        "schema":StructType([
    StructField("NrUncoCta",    StringType(),       True),
    StructField("CnpjGbd",      StringType(),       True),
    StructField("TsAclt",       StringType(),       True),
    StructField("Cli_IdfcCli",  StringType(),       True), 
    StructField("TipCta",       StringType(),       True),
    StructField("JstCta",       StringType(),       True),
    StructField("Opr_NrCtrt",   StringType(),       True),
    StructField("Opr_NrFat",    StringType(),       True),
    StructField("ObsCta",       StringType(),       True), 
    StructField("CdOcrCta",     IntegerType(),      True),
    StructField("DT_REC_CTA",   DateType(),         True), 
    StructField("DT_STATUS",    DateType(),         True),
    StructField("DT_RESOLUCAO", DateType(),         True),
    StructField("ID_FLUXO",     IntegerType(),      False), 
    StructField("DT_HR_CARGA",  TimestampType(),    False) 
      ])
    }

    # SCHEMA DA TABELA DE OPT-OUT VIGENTE
    TB_CADPOS_OPT_OUT = {
        "name": "tb_cadpos_opt_out",
        "schema":StructType([
    StructField("PK_SEQ",       IntegerType(),      True),
    StructField("IDFCCLI",      StringType(),       True)
      ])
    }

    # SCHEMA DA TABELA RAW DO ACPT103
    TB_CADPOS_ACPT103_RAW = {
        "name": "tb_cadpos_acpt103_raw",
        "schema": StructType([
            StructField("CnpjOgm",          StringType(),    True),
            StructField("DtRms",            StringType(),    True),
            StructField("NmOgm",            StringType(),    True),
            StructField("NrRms",            StringType(),    True),
            StructField("SeqlRms",          StringType(),    True),
            StructField("CdEstCli",         StringType(),    True),
            StructField("CnpjGstCnct",      StringType(),    True),
            StructField("IdfcCli",          StringType(),    True),
            StructField("TipCli",           StringType(),    True),
            StructField("TsCnct",           StringType(),    True),
            StructField("dt_processamento", TimestampType(), True),
            StructField("dt_arquivo",       DateType(),      True),
            StructField("nm_arquivo",       StringType(),    True),
            StructField("tipo_elemento",    StringType(),    True),
            StructField("nr_lote",          IntegerType(),   True)
        ])
    }

    # SCHEMA DA TABELA DE HISTÓRICO DO ACPT111
    TB_CADPOS_ACPT111_HIST = {
        "name": "tb_cadpos_acpt111_hist",
        "schema": StructType([
            StructField("CnpjIf",                 StringType(), True),
            StructField("CmdoRms",                StringType(), True),
            StructField("NrRms",                  IntegerType(), True),
            StructField("SeqlRms",                IntegerType(), True),
            StructField("DtRms",                  StringType(), True),
            StructField("DtRefBaseItno",          StringType(), True),
            StructField("NrRmsRlc",               StringType(), True),
            StructField("FmtRms",                 StringType(), True),
            StructField("TipCli",                 IntegerType(), True),
            StructField("IdfcCli",                StringType(), True),
            StructField("NmCli",                  StringType(), True),
            StructField("NtzRlc",                 IntegerType(), True),
            StructField("CmdoCli",                StringType(), True),
            StructField("NrCtrt",                 StringType(), True),
            StructField("DtCtrc",                 StringType(), True),
            StructField("CmdoOpr",                StringType(), True),
            StructField("TipRst",                 StringType(), True),
            StructField("NrFat",                  StringType(), True),
            StructField("DtVnctFatSrvCnt",        StringType(), True),
            StructField("VlFatSrvCnt",            StringType(), True),
            StructField("CmdoFatSrvCnt",          StringType(), True),
            StructField("TipRstFat",              StringType(), True),
            StructField("DtAprc",                 StringType(), True),
            StructField("TipFat",                 StringType(), True),
            StructField("CdMdld",                 StringType(), True),
            StructField("StFat",                  StringType(), True),
            StructField("DtPagtoFatSrvCnt",       StringType(), True),
            StructField("VlPgtoFatSrvCnt",        StringType(), True),
            StructField("dt_geracao_arquivo",     DateType(), True),
            StructField("dt_hr_geracao_arquivo", TimestampType(), True)
        ])
    }


# COMMAND ----------

class CadPosTableManager:
    
    # @staticmethod
    # def fn_cadpos_create_table_if_not_exists(spark, table_name, table_schema):
    #     """
    #     Verifica se uma tabela existe. Se não existir, cria usando o PySpark.
    #     """
    #     if not spark.catalog.tableExists(table_name):
    #         # CRIA DATAFRAME VAZIO BASEADO EM SCHEMA
    #         df_empty = spark.createDataFrame([], schema=table_schema)
            
    #         # SALAVA COMO DELTA TABLE
    #         df_empty.write.format("delta") \
    #             .mode("overwrite") \
    #             .saveAsTable(table_name)
            
    #         print(f"✅ Tabela criada com sucesso: {table_name}")
    #     else:
    #         print(f"ℹ️ Tabela já existente: {table_name}")
        
    #     # CARREGA A TABELA PARA USO
    #     return spark.table(table_name)

    @staticmethod
    def init_table(spark, table_config):
        """
        Agora recebe apenas o dicionário da tabela!
        """
        table_name = table_config["name"]
        table_schema = table_config["schema"]
        
        full_path = f"{LoaderConstants.DEFAULT_CATALOG}.{XMLGeneratorUtility.Parameters.Schemas.SCHEMA.value}.{table_name}"
        
        if not spark.catalog.tableExists(full_path):
            spark.createDataFrame([], schema=table_schema) \
                 .write.format("delta") \
                 .mode("overwrite") \
                 .saveAsTable(full_path)
            print(f"✅ Tabela criada: {full_path}")
        
        return spark.table(full_path)




# COMMAND ----------

# class CadPosGerenciador:
    
#     @staticmethod
#     def garantir_tabela(spark, nome_tabela, schema_definido):
#         """
#         Verifica se uma tabela existe. Se não existir, cria usando o PySpark.
#         """
#         if not spark.catalog.tableExists(nome_tabela):
#             # Cria o DataFrame vazio com o desenho (schema) passado
#             df_vazio = spark.createDataFrame([], schema=schema_definido)
            
#             # Salva como tabela Delta
#             df_vazio.write.format("delta") \
#                 .mode("overwrite") \
#                 .saveAsTable(nome_tabela)
            
#             print(f"✅ Tabela criada com sucesso: {nome_tabela}")
#         else:
#             print(f"ℹ️ Tabela já existente: {nome_tabela}")
        
#         # Retorna a tabela carregada para uso imediato
#         return spark.table(nome_tabela)