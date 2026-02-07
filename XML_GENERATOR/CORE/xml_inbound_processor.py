# Databricks notebook source
# MAGIC %md
# MAGIC # Processador de Arquivos XML Inbound
# MAGIC
# MAGIC Este notebook implementa a funcionalidade base para processamento de arquivos XML inbound, incluindo:
# MAGIC - Descriptografia de arquivos
# MAGIC - Descompactação de arquivos ZIP
# MAGIC - Validação contra XSD
# MAGIC - Logging de eventos
# MAGIC
# MAGIC | Camada      | Domínio     | Entidade    |
# MAGIC | ----------  | ----------  | ----------  |
# MAGIC | Utility     | CADPOS      | XML         |

# COMMAND ----------

# MAGIC %run /Repos/NIE/NIE_DATABRICKS/15-LOADER/LIB/loader_constants

# COMMAND ----------

# DBTITLE 1,Carrega o notebook de configuração
# MAGIC %run ../UTILITY/xml_generator_config

# COMMAND ----------

# DBTITLE 1,Carrega o notebook de utilities
# MAGIC %run ../UTILITY/xml_generator_utility

# COMMAND ----------

# DBTITLE 1,Configuração do logging
#logging.basicConfig(level=logging.INFO)
#logger = logging.getLogger(__name__)

# COMMAND ----------

# DBTITLE 1,OLD - Responsável pelo processamento de arquivos XML inbound
# class XMLInboundProcessor:
#     """
#     Classe base para processamento de arquivos XML inbound.
#     Implementa funcionalidades comuns como descriptografia, descompactação, validação XSD
#     e carregamento em tabelas raw do Databricks.
#     O processador é agnóstico em relação ao tipo de arquivo, utilizando a configuração
#     e os validadores XSD para determinar como processar cada arquivo.
#     """

#     def __init__(self, spark: SparkSession):
#         """
#         Inicializa o processador com uma sessão Spark.
#         :param spark: Sessão Spark para operações com dados
#         """
#         self.spark = spark
#         self.xml_util = XMLGeneratorUtility(spark)
#         # self.config = self.xml_util.load_config(self.xml_util.Parameters.Tables.CONFIG_CRYPTO.value)
#         self.config = self.xml_util.load_config(self.xml_util.Parameters.Tables.CONFIG.value)
#         self.xsd_validators = self.xml_util.load_xsd_validators(self.config)

#         self.sequence = None
#         self.emissor = None
#         self.target_cnpj = None
#         self.batch_number = None
#         self.encrypted_file_path = None
#         self.id_fluxo = None
    

#     def _persist_log_info(self, batch_number, sequence, encrypted_file_path, emissor, 
#                          target_cnpj, id_fluxo, id_processo, status_processo, cd_evento):
#         """
#         Persiste informações de log sobre o processamento de um arquivo.
#         Este método constrói um registro de log detalhado a partir dos parâmetros fornecidos,
#         incluindo números de remessa, caminhos de arquivo, emissores e destinatários,
#         status do processo e códigos de evento. Ele utiliza uma conexão de banco de
#         dados para inserir a entrada de log, registrando o sucesso ou falha da operação.
#         Args:
#             batch_number (str ou int): O número do lote ou remessa.
#             sequence (str ou int): O número sequencial dentro do lote.
#             encrypted_file_path (str): O caminho para o arquivo criptografado processado.
#             emissor (str): O CNPJ do emissor do arquivo.
#             target_cnpj (str): O CNPJ do destinatário do arquivo.
#             id_fluxo (str ou int): O identificador do fluxo de processamento.
#             id_processo (str ou int): O identificador único da instância de processamento.
#             status_processo (str): O status atual do processo (ex: "Sucesso", "Falha").
#             cd_evento (str ou int): O código do evento de log.
#         Returns:
#             None: O método não retorna nenhum valor.
#         Raises:
#             Exception: Se houver um erro durante a criação do registro de log ou
#                 ao tentar persistir os dados no banco de dados.
#         """
#         try:
            
#             log_entry = {
#                 'FK_CD_EVENTO': cd_evento,
#                 'NR_REMESSA': batch_number,
#                 'NR_SEQUENCIAL': sequence,
#                 'NM_ARQUIVO': encrypted_file_path,
#                 'FK_DESC_EMISSOR': self.xml_util.Parameters.CNPJ.from_cnpj(emissor) if emissor else None,
#                 'FK_DESC_DESTINATARIO': self.xml_util.Parameters.CNPJ.from_cnpj(target_cnpj) if target_cnpj else None,
#                 'FK_ID_FLUXO': id_fluxo,
#                 'FK_CD_STATUS_PROCESSO': status_processo,  # Sucesso
#                 'FK_ID_STATUS': id_processo, 
#                 'FK_CD_ERRO': None,
#                 'DT_RECEBIMENTO': datetime.now(),
#                 'DT_GERACAO': datetime.now(),
#                 'ORIGEM': 'GBD'
#             }
            
#             conn = self.xml_util.Parameters.DBConnection(self.spark)
#             conn._log_registry([log_entry])
#             logger.info("✅ Resultado do processamento registrado com sucesso")
                
#         except Exception as e:
#                 logger.error(f"❌ Erro ao registrar resultado do processamento: {str(e)}")


#     def _validate_file_size(self, file_path: str) -> bool:
#         """
#         Valida se o tamanho do arquivo está dentro do limite permitido (50MB).
#         :param file_path: Caminho do arquivo
#         :return: True se o tamanho for válido, False caso contrário
#         """
#         try:
#             file_size = os.path.getsize(file_path)
#             max_size = 50 * 1024 * 1024  # 50MB em bytes
#             return file_size <= max_size
#         except Exception as e:
#             logger.error(f"❌ Erro ao validar tamanho do arquivo: {str(e)}")
#             return False

#     def _load_to_raw_table(self, df: DataFrame, structure: str, batch_number: str = None) -> None:
#         """
#         Carrega os dados do DataFrame em uma tabela raw do Databricks.
#         :param df: DataFrame Spark com os dados
#         :param structure: Identificador da estrutura (ex: "ACPT103")
#         :param batch_number: Número do lote (opcional)
#         """
#         try:
#             # Adiciona colunas de controle
#             df_with_metadata = df.withColumn("dt_processamento", current_timestamp()) \
#                                 .withColumn("dt_arquivo", current_date()) \
#                                 .withColumn("nm_arquivo", lit(structure)) \
#                                 .withColumn("tipo_elemento", lit("ACPT103")) \
#                                 .withColumn("nr_lote", lit(self.batch_number))
            
#             # Define o nome da tabela raw
#             cadpos_schema = self.xml_util.Parameters.Schemas.SCHEMA.value
#             raw_table_name = f"{LoaderConstants.DEFAULT_CATALOG}.{cadpos_schema}.cadpos_{structure.lower()}_raw"
#             logger.info(f"⚠️ Iniciando processo de persistência na tabela: {raw_table_name}")
            
#             # Carrega os dados na tabela raw
#             df_with_metadata.write \
#                 .mode("append") \
#                 .format("delta") \
#                 .saveAsTable(raw_table_name)
            
#             logger.info(f"✅ Dados carregados com sucesso na tabela {raw_table_name}")
        
#         except Exception as e:
#             error_msg = f"❌ Erro ao carregar dados na tabela raw: {str(e)}"
#             logger.error(error_msg)
#             raise Exception(error_msg)

#     def _parse_xml_to_dataframe(self, xml_path: str, xsd_path: str, list_explode: list, root_node: str) -> DataFrame:
#         """
#         Analisa um arquivo XML e o converte para um DataFrame do Spark.
#         Este método lê um arquivo XML, valida sua estrutura com um XSD fornecido e o carrega
#         em um DataFrame. Ele, então, percorre uma lista de colunas, aplica a operação
#         'explode' para achatar estruturas de array e renomeia quaisquer colunas que
#         comecem com sublinhado. Finalmente, todas as colunas no DataFrame resultante
#         são convertidas para o tipo string.
#         Args:
#             xml_path (str): O caminho completo para o arquivo XML a ser processado.
#             xsd_dir (str): O diretório que contém o arquivo de esquema XSD usado
#                 para a validação.
#             list_explode (list): Uma lista com os nomes das colunas (tags) que
#                 devem ser achatadas usando a função explode.
#             root_node (str): O nome da tag raiz no documento XML que serve como o
#                 ponto de entrada para cada linha.
#         Returns:
#             DataFrame: Um DataFrame do Spark com os dados transformados, onde todas
#                 as colunas são do tipo string.
#         Raises:
#             Exception: Se ocorrer qualquer erro durante a análise do XML, validação
#                 do esquema ou nas etapas de transformação do DataFrame.
#         """
#         try:
#             logger.info(f"✅ Transformando arquivo XML em DataFrame") 
#             current_df = spark.read.format("xml") \
#                 .option("rowTag", root_node) \
#                 .option("rowValidationXSDPath", xsd_path) \
#                 .load(xml_path)

#             logger.info(f"✅ Realizando explode nos campos: {list_explode}") 
#             for col_name in list_explode:

#                 logger.info(f"✅ Realizando explode no campo: {col_name}") 
#                 if col_name in current_df.schema.names:
#                     alias_name = f"exploded_{col_name}"
#                     current_df = current_df.withColumn(alias_name, explode(col_name))
#                     current_df = current_df.drop(col_name)

#                     exploded_schema = current_df.schema[f"exploded_{col_name}"].dataType
#                     final_cols = [col(c) for c in current_df.columns if c != col_name]
#                     final_cols += [col(f"exploded_{col_name}.{field.name}").alias(field.name) for field in exploded_schema.fields]
#                     current_df = current_df.select(final_cols)
#                     current_df = current_df.drop(f"exploded_{col_name}")

#                     for c in current_df.columns:
#                         if c.startswith('_'):
#                             new_name = c.lstrip('_')
#                             current_df = current_df.withColumnRenamed(c, new_name)

#             logger.info(f"✅ Convertendo campos para string") 
#             for col_name in current_df.columns:
#                 current_df = current_df.withColumn(col_name, col(col_name).cast("string"))

#             return current_df
        
#         except Exception as e:
#             error_msg = f"❌ Erro ao converter XML para DataFrame: {str(e)}"
#             logger.error(error_msg)
#             raise Exception(error_msg)

    
#     def _generate_xml(self, dir_processed: str, pgp_file: str, sg_file_prefix: str):
#         """
#         Processa um arquivo PGP criptografado para gerar um arquivo XML validado.
#         Esta função executa as seguintes etapas:
#         1. Constrói o caminho completo do arquivo PGP a partir do diretório e nome do arquivo.
#         2. Valida o tamanho do arquivo para garantir que não exceda o limite de 50MB.
#         3. Descriptografa o arquivo PGP usando a classe `Cryptography`.
#         4. Valida a estrutura do arquivo XML gerado contra um esquema XSD (XML Schema Definition).
#         5. Retorna o caminho do arquivo XML validado.
#         Args:
#             dir_processed (str): O diretório onde o arquivo PGP está localizado.
#             pgp_file (str): O nome do arquivo PGP criptografado.
#             sg_file_prefix (str): O prefixo do arquivo que define a estrutura de dados (ex: 'ACPT103').
#         Returns:
#             str: O caminho completo para o arquivo XML decriptografado e validado.
#         Raises:
#             ValueError: Se o arquivo exceder o limite de tamanho, a descriptografia falhar, ou a validação XML falhar.
#         """
#         path_pgp_file = self.xml_util.build_path(dir_processed, pgp_file)

#         logger.info(f"✅ Validando tamanho do arquivo") 
#         if not self._validate_file_size(path_pgp_file):
#                     raise ValueError("❌ Arquivo excede o limite de 50MB")

#         # Descriptografa o arquivo usando Cryptography 
#         logger.info(f"✅ Realizando a decriptografia do arquivo pgp e gerando o XML")
#         crypto = self.xml_util.Cryptography(self.xml_util, self.xml_util.Parameters.FilePrefix(sg_file_prefix))
#         xml_input_path = crypto.decrypt_and_verify(pgp_file)
#         xml_input_str = str(xml_input_path)

#         logger.info(f"✅ Validando o arquivo XML") 
#         if not xml_input_str.endswith('.xml'):
#             xml_input_str = f"{xml_input_str}.xml"

#         with open(xml_input_str, 'rb') as f:
#             xml_bytes = f.read()

#         is_valid, message = self.xml_util.validate_xml(xml_bytes, sg_file_prefix)

#         if not is_valid:
#             logger.error(f"❌ Arquivo {xml_input_str} inválido:\n{message}")
#             raise ValueError(f"❌ Arquivo {xml_input_str} inválido:\n{message}")
        
#         return xml_input_str

#     def process_inbound_file(self, sg_file_prefix: str, list_explode: list, root_node: str):
#         """
#         Processa arquivos de entrada (inbound), validando-os, movendo-os e transformando-os de XML para DataFrame.
#         Esta função executa as seguintes etapas:
#         1. Valida se existe um validador XSD para a estrutura de arquivo especificada.
#         2. Verifica se os parâmetros `list_explode` e `root_node` foram fornecidos.
#         3. Localiza e copia os arquivos dos diretórios de entrada para uma área de processamento.
#         4. Lê e processa cada arquivo XML, extraindo informações como emissor, CNPJ, e número do lote.
#         5. Transforma os dados XML em um DataFrame do Spark.
#         6. Realiza uma união de todos os DataFrames processados.
#         7. Persiste o DataFrame final em uma tabela "raw".
#         8. Registra o status do processamento (sucesso ou falha) em uma tabela de log.
#         Args:
#             sg_file_prefix (str): O prefixo do arquivo que define a estrutura de dados (ex: 'ACPT103').
#             list_explode (list): Uma lista de elementos XML a serem expandidos para colunas.
#             root_node (str): O nó raiz do documento XML a ser processado.
#         Raises:
#             ValueError: Se o validador XSD, a lista de explode, ou o nó raiz não forem encontrados.
#             Exception: Captura e trata outros erros que possam ocorrer durante o processamento de arquivos.
#         """
#         logger.info(f"✅ Iniciando o processo de inbound dos arquivos: {sg_file_prefix}")
#         logger.info("✅ Verificando se existe validador XSD para a estrutura")
#         if sg_file_prefix not in self.xsd_validators:
#                 raise ValueError(f"❌ Validador XSD não encontrado para a estrutura: {sg_file_prefix}")
        
#         try:
#             file_prefix = self.xml_util.Parameters.FilePrefix(sg_file_prefix)
#         except ValueError:
#             raise ValueError(f"❌  Estrutura não encontrada: {structure}")

#         if list_explode:
#             logger.info(f"✅ Lista explode encontrada: {list_explode}")
#         else:
#             raise ValueError(f"❌  Lista explode não encontrada: {structure}")

#         if root_node:
#             logger.info(f"✅ Root node encontrado: {root_node}")
#         else:
#             raise ValueError(f"❌  Root node não encontrado: {root_node}")

#         file_prefix = self.xml_util.Parameters.FilePrefix(sg_file_prefix)
#         config_gbds = self.xml_util.get_config(sg_file_prefix)
        
    
#         logger.info("✅ Verificando se os diretórios existem, caso encontre os arquivos serão movidos para a área do cadastro positivo.")
#         list_dir = []
#         for gbd_condig in config_gbds:

#             pgp_input_long_dir_adf = gbd_condig['pgp_input_long_dir_adf']
                                                  
#             pgp_input_long_dir_adf_date = self.xml_util.build_str_dated_path(pgp_input_long_dir_adf)
#             pgp_input_long_dir = gbd_condig['pgp_input_long_dir']
#             pgp_input_long_dir_date = self.xml_util.build_str_dated_path(pgp_input_long_dir)
            
#             try:
#                 dbutils.fs.ls(pgp_input_long_dir_adf_date)                
#                 logger.info(f"✅ Diretório encontrado: {pgp_input_long_dir_adf_date}")
#                 source_path = f"{pgp_input_long_dir_adf_date}"
#                 dest_path = f"{pgp_input_long_dir_date}"
#                 logger.info("✅ Copiando arquivos para a área de diretório do cadastro positivo.")
#                 dbutils.fs.cp(source_path, dest_path, recurse=True)
#                 list_dir.append(pgp_input_long_dir_date)

#             except Exception as e:
#                 # Captura a exceção e verifica se é um erro de "Arquivo Não Encontrado".
#                 if "FileNotFoundException" in str(e):
#                     logger.info(f"⚠️ Diretório não encontrado: {str(pgp_input_long_dir_adf_date)}")
#                 else:
#                     raise e
        
#         logger.info(f"⚠️ Quantidade de diretório(s) encontrados: {len(list_dir)}.")
#         for dir_processed in list_dir:
            
#             try:
# # ================================================================================================================================
#                 # SOLUÇÃO PARA DESCARTAR DO LIST_FILES O ARQUIVO BASTÃO
#                 # 1. Pega a lista inicial de todos os arquivos no diretório
#                 # initial_files = [ item for item in dbutils.fs.ls(dir_processed) if not item.name.endswith('/')]

#                 # # ---- INÍCIO DA NOVA LÓGICA DE FILTRAGEM ----

#                 # if not initial_files:
#                 #     logger.warning(f"⚠️ Nenhum arquivo encontrado no diretório {dir_processed}. Pulando para o próximo.")
#                 #     continue # Pula para o próximo diretório se este estiver vazio

#                 # files_with_sequence = []
#                 # for file_info in initial_files:
#                 #     try:
#                 #         # Tenta extrair o número sequencial do nome do arquivo
#                 #         # Ex: ACPT103_29341643_61856571_20250901_00005.pgp -> parts[4] -> 00005.pgp -> 5
#                 #         parts = file_info.name.split('_')
#                 #         sequence_num = int(parts[4].split('.')[0])
#                 #         files_with_sequence.append({'info': file_info, 'seq': sequence_num})
#                 #     except (IndexError, ValueError) as e:
#                 #         logger.warning(f"⚠️ Não foi possível extrair o sequencial do arquivo {file_info.name}. Ele será incluído no processamento. Erro: {e}")
#                 #         # Adiciona com um sequencial padrão para não ser o maior, mas ainda ser processado se necessário
#                 #         files_with_sequence.append({'info': file_info, 'seq': -1}) 

#                 # # Identifica o maior número sequencial
#                 # if files_with_sequence:
#                 #     max_sequence = max(f['seq'] for f in files_with_sequence)
                    
#                 #     # Encontra o arquivo correspondente ao maior sequencial
#                 #     file_to_discard = next((f['info'] for f in files_with_sequence if f['seq'] == max_sequence), None)

#                 #     # Cria a lista final de arquivos, excluindo o arquivo "bastão"
#                 #     if file_to_discard:
#                 #         logger.warning(f"🤚 Arquivo identificado como 'bastão' (maior sequencial: {max_sequence}) e será descartado: {file_to_discard.name}")
#                 #         list_files = [f['info'] for f in files_with_sequence if f['seq'] != max_sequence]
#                 #     else:
#                 #         # Se algo der errado, processa todos por segurança
#                 #         list_files = initial_files
#                 # else:
#                 #     list_files = initial_files # Se nenhum sequencial foi extraído, processa todos
                
#                 # ---- FIM DA NOVA LÓGICA DE FILTRAGEM ----

#                 # xml_files = []
#                 # processed_dfs = []
# # ================================================================================================================================
                
#                 list_files = [ item for item in dbutils.fs.ls(dir_processed) if not item.name.endswith('/')]
#                 xml_files = []
#                 processed_dfs = []

#                 for file_processed in list_files:
                    
#                     logger.info(f"✅ Recuperando dados do arquivo") 
#                     pgp_file = file_processed.name

#                     parts = pgp_file.split('_')
#                     self.sequence = parts[4].split('.')[0]
#                     self.emissor = parts[1]
#                     self.target_cnpj = parts[2]
#                     self.batch_number = int(parts[3])
#                     self.encrypted_file_path = pgp_file
                    
#                     cfgs = self.xml_util.get_config(sg_file_prefix)
#                     xsd_dir = cfgs[0]["xsd_path"]

#                     try:
#                         file_prefix = self.xml_util.Parameters.FilePrefix(sg_file_prefix)
#                         self.id_fluxo = self.xml_util.Parameters.IdFluxo.from_file_prefix(file_prefix)
#                     except ValueError:
#                         logger.warning(f"⚠️ IdFluxo não encontrado para a estrutura {file_prefix}, usando None")
#                         self.id_fluxo = None

#                     logger.info(f"✅ Processando os arquivos do diretório: {pgp_file}")
#                     xml_input_str = self._generate_xml(dir_processed, pgp_file, sg_file_prefix)
#                     xml_files.append(xml_input_str)
                
#                 logger.info(f"✅ Transformando arquivos XML em DF") 
#                 for xml_file in xml_files:
#                     df = self._parse_xml_to_dataframe(xml_file, xsd_dir, list_explode, root_node)
#                     processed_dfs.append(df)
                
#                 if processed_dfs:
#                     logger.info(f"✅ Union nos dataframes")
#                     final_df = reduce(DataFrame.unionAll, processed_dfs)
#                     logger.info(f"✅ Dados persistidos na tabela raw com sucesso")    
#                     self._load_to_raw_table(final_df, file_prefix, self.batch_number)

#                 # Registra o sucesso no log usando a utility diretamente
#                 self._persist_log_info(batch_number=self.batch_number, sequence=self.sequence, 
#                                        encrypted_file_path=self.encrypted_file_path, emissor=self.emissor, 
#                                        target_cnpj=self.target_cnpj, id_fluxo=self.id_fluxo, id_processo=1, 
#                                        status_processo=1, cd_evento=1)
            
#             except Exception as e:

#                 error_msg = f"❌ Erro no processamento do arquivo {self.encrypted_file_path}: {str(e)}"
#                 logger.error(error_msg)
            
#                 # Registra o sucesso no log usando a utility diretamente
#                 self._persist_log_info(batch_number=self.batch_number, sequence=self.sequence, 
#                                     encrypted_file_path=self.encrypted_file_path, emissor=self.emissor, 
#                                     target_cnpj=self.target_cnpj, id_fluxo=self.id_fluxo, id_processo=1, 
#                                     status_processo=0, cd_evento=4)

# COMMAND ----------

# DBTITLE 1,Responsável pelo processamento de arquivos XML inbound
class XMLInboundProcessor:
    """
    Classe base para processamento de arquivos XML inbound.
    Implementa funcionalidades comuns como descriptografia, descompactação, validação XSD
    e carregamento em tabelas raw do Databricks.
    O processador é agnóstico em relação ao tipo de arquivo, utilizando a configuração
    e os validadores XSD para determinar como processar cada arquivo.
    """

    def __init__(self, spark: SparkSession):
        """
        Inicializa o processador com uma sessão Spark.
        :param spark: Sessão Spark para operações com dados
        """
        self.spark = spark
        self.xml_util = XMLGeneratorUtility(spark)
        # self.config = self.xml_util.load_config(self.xml_util.Parameters.Tables.CONFIG_CRYPTO.value)
        self.config = self.xml_util.load_config(self.xml_util.Parameters.Tables.CONFIG.value)
        self.xsd_validators = self.xml_util.load_xsd_validators(self.config)

        self.sequence = None
        self.emissor = None
        self.target_cnpj = None
        self.batch_number = None
        self.encrypted_file_path = None
        self.id_fluxo = None

    def _persist_log_info(self, batch_number, sequence, encrypted_file_path, emissor, 
                         target_cnpj, id_fluxo, id_processo, status_processo, cd_evento):
        """
        Persiste informações de log sobre o processamento de um arquivo.
        Este método constrói um registro de log detalhado a partir dos parâmetros fornecidos,
        incluindo números de remessa, caminhos de arquivo, emissores e destinatários,
        status do processo e códigos de evento. Ele utiliza uma conexão de banco de
        dados para inserir a entrada de log, registrando o sucesso ou falha da operação.
        Args:
            batch_number (str ou int): O número do lote ou remessa.
            sequence (str ou int): O número sequencial dentro do lote.
            encrypted_file_path (str): O caminho para o arquivo criptografado processado.
            emissor (str): O CNPJ do emissor do arquivo.
            target_cnpj (str): O CNPJ do destinatário do arquivo.
            id_fluxo (str ou int): O identificador do fluxo de processamento.
            id_processo (str ou int): O identificador único da instância de processamento.
            status_processo (str): O status atual do processo (ex: "Sucesso", "Falha").
            cd_evento (str ou int): O código do evento de log.
        Returns:
            None: O método não retorna nenhum valor.
        Raises:
            Exception: Se houver um erro durante a criação do registro de log ou
                ao tentar persistir os dados no banco de dados.
        """
        try:
            
            log_entry = {
                'FK_CD_EVENTO': cd_evento,
                'NR_REMESSA': batch_number,
                'NR_SEQUENCIAL': sequence,
                'NM_ARQUIVO': encrypted_file_path,
                'FK_DESC_EMISSOR': self.xml_util.Parameters.CNPJ.from_cnpj(emissor) if emissor else None,
                'FK_DESC_DESTINATARIO': self.xml_util.Parameters.CNPJ.from_cnpj(target_cnpj) if target_cnpj else None,
                'FK_ID_FLUXO': id_fluxo,
                'FK_CD_STATUS_PROCESSO': status_processo,  # Sucesso
                'FK_ID_STATUS': id_processo, 
                'FK_CD_ERRO': None,
                'DT_RECEBIMENTO': datetime.now(),
                'DT_GERACAO': datetime.now(),
                'ORIGEM': 'GBD'
            }
            
            conn = self.xml_util.Parameters.DBConnection(self.spark)
            conn._log_registry([log_entry])
            logger.info("✅ Resultado do processamento registrado com sucesso")
                
        except Exception as e:
                logger.error(f"❌ Erro ao persistir o log do processamento: {str(e)}")

    def _validate_file_size(self, file_path: str) -> bool:
        """
        Valida se o tamanho do arquivo está dentro do limite permitido (50MB).
        :param file_path: Caminho do arquivo
        :return: True se o tamanho for válido, False caso contrário
        """
        try:
            file_size = os.path.getsize(file_path)
            max_size = 50 * 1024 * 1024  # 50MB em bytes
            return file_size <= max_size
        except Exception as e:
            logger.error(f"❌ Erro ao validar tamanho do arquivo: {str(e)}")
            return False

    def _load_to_raw_table(self, df: DataFrame, structure: str, batch_number: str = None) -> None:
        """
        Carrega os dados do DataFrame em uma tabela raw do Databricks.
        :param df: DataFrame Spark com os dados
        :param structure: Identificador da estrutura (ex: "ACPT103")
        :param batch_number: Número do lote (opcional)
        """
        try:
            # Adiciona colunas de controle
            # EM 31/10/2025 ALTERADO O TRECHO QUE GRAVA O NOME DO ARQUIVO:
                # DE .withColumn("nm_arquivo", lit(structure)) \ 
                # PARA: .withColumn("nm_arquivo", lit(self.encrypted_file_path))\
            df_with_metadata = df.withColumn("dt_processamento", current_timestamp()) \
                                .withColumn("dt_arquivo", current_date()) \
                                .withColumn("nm_arquivo", lit(self.encrypted_file_path))\
                                .withColumn("tipo_elemento", lit(structure)) \
                                .withColumn("nr_lote", lit(self.batch_number))
            
            # Define o nome da tabela raw
            cadpos_schema = self.xml_util.Parameters.Schemas.SCHEMA.value
            raw_table_name = f"{LoaderConstants.DEFAULT_CATALOG}.{cadpos_schema}.tb_cadpos_{structure.lower()}_raw"
            logger.info(f"⏳ Iniciando processo de persistência na tabela: {raw_table_name}")
            
            # Carrega os dados na tabela raw
            df_with_metadata.write \
                .mode("append") \
                .format("delta") \
                .saveAsTable(raw_table_name)
            
            logger.info(f"✅ Dados carregados com sucesso na tabela {raw_table_name}")
        
        except Exception as e:
            error_msg = f"❌ Erro ao carregar dados na tabela raw: {str(e)}"
            logger.error(error_msg)
            raise Exception(error_msg)

    def _parse_xml_to_dataframe(self, xml_path: str, xsd_path: str, list_explode: list, root_node: str) -> DataFrame:
        """
        Analisa um arquivo XML e o converte para um DataFrame do Spark.
        Converte estruturas aninhadas para strings no formato {valor1, valor2}.
        """
        try:
            
            logger.info(f"✅ Transformando arquivo XML em DataFrame") 
            current_df = spark.read.format("xml") \
                .option("rowTag", root_node) \
                .option("rowValidationXSDPath", xsd_path) \
                .load(xml_path)
            
            # Lista para rastrear quais colunas foram explodidas
            processed_explode_cols = []
            
            # Converte STRUCTs únicos para arrays (XML com apenas 1 ocorrência)
            for col_name in list_explode:
                if col_name in current_df.columns:
                    col_type = current_df.schema[col_name].dataType
                    if isinstance(col_type, StructType):
                        logger.warning(
                            f"⚠️ '{col_name}' é STRUCT mas deveria ser ARRAY (XML tem apenas 1 elemento). "
                            f"Convertendo para array com 1 elemento."
                        )
                        current_df = current_df.withColumn(col_name, array(col(col_name)))
            
            # PASSO 1: Processa explode de arrays
            for col_name in list_explode:
                
                if col_name not in current_df.schema.names:
                    logger.info(f"ℹ️ Campo '{col_name}' não presente neste XML (opcional). Pulando.")
                    continue
                
                col_type = current_df.schema[col_name].dataType
                
                # CASO 1: Coluna é um ARRAY - Faz explode
                if isinstance(col_type, ArrayType):
                    logger.info(f"✅ Campo '{col_name}' é ARRAY - Realizando explode")
                    
                    alias_name = f"exploded_{col_name}"
                    current_df = current_df.withColumn(alias_name, explode(col_name))
                    current_df = current_df.drop(col_name)

                    exploded_schema = current_df.schema[alias_name].dataType
                    
                    if isinstance(exploded_schema, StructType):
                        final_cols = [col(c) for c in current_df.columns if c != alias_name]
                        
                        for field in exploded_schema.fields:
                            final_cols.append(col(f"{alias_name}.{field.name}").alias(field.name))
                        
                        current_df = current_df.select(final_cols)
                    
                    current_df = current_df.drop(alias_name)
                    processed_explode_cols.append(col_name)
                    
                # CASO 2: Coluna é STRUCT - Mantém como STRUCT
                elif isinstance(col_type, StructType):
                    logger.info(f"✅ Campo '{col_name}' é STRUCT único - Será convertido para string depois")
                    
                else:
                    logger.warning(
                        f"⚠️ Campo '{col_name}' não é ARRAY nem STRUCT (tipo: {col_type}). "
                        f"Mantendo como está."
                    )
            
            # PASSO 2: Renomeia colunas de atributos XML (remove prefixo _)
            logger.info(f"✅ Renomeando colunas de atributos XML (remover prefixo _)") 
            rename_count = 0
            for c in current_df.columns:
                if c.startswith('_'):
                    new_name = c.lstrip('_')
                    current_df = current_df.withColumnRenamed(c, new_name)
                    rename_count += 1
            
            logger.info(f"   ✓ {rename_count} colunas renomeadas")

            # PASSO 3: Converte STRUCTs para strings
            logger.info(f"✅ Convertendo STRUCTs para strings (formato {{val1, val2}})") 
            
            for field in current_df.schema.fields:
                col_name = field.name
                col_type = field.dataType
                
                if col_name in processed_explode_cols:
                    continue
                
                if isinstance(col_type, StructType):
                    logger.info(f"   Convertendo STRUCT '{col_name}' para string formatada")
                    string_expr = self._struct_to_string_expr(col_name, col_type)
                    current_df = current_df.withColumn(col_name, string_expr)
                else:
                    current_df = current_df.withColumn(col_name, col(col_name).cast("string"))

            # PASSO 4: Adiciona colunas NULL para Cli e Opr caso não existam
            if "Cli" not in current_df.columns:
                logger.info(f"ℹ️ Adicionando coluna 'Cli' com valor NULL")
                current_df = current_df.withColumn("Cli", lit(None).cast("string"))
            
            if "Opr" not in current_df.columns:
                logger.info(f"ℹ️ Adicionando coluna 'Opr' com valor NULL")
                current_df = current_df.withColumn("Opr", lit(None).cast("string"))
            
            # PASSO 5: Valida resultado
            record_count = current_df.count()
            logger.info(f"📊 Total de registros processados: {record_count}")
            
            if record_count == 0:
                logger.error(f"❌ ATENÇÃO: DataFrame está VAZIO após processamento!")
            
            return current_df
        
        except Exception as e:
            error_msg = f"❌ Erro ao converter XML para DataFrame: {str(e)}"
            logger.error(error_msg)
            logger.error(traceback.format_exc())
            raise Exception(error_msg)

    def _struct_to_string_expr(self, struct_col_name: str, struct_type: StructType):
        """
        Converte um STRUCT do Spark para string no formato {val1, val2, val3}.
        
        Suporta STRUCTs aninhados (processamento recursivo).
        Substitui valores NULL ou strings vazias por "null".
        
        Args:
            struct_col_name (str): Nome da coluna STRUCT (ex: "Cli", "Opr")
            struct_type (StructType): Tipo de dados do STRUCT
        
        Returns:
            Column: Expressão Spark que converte o STRUCT para string formatada
            
        Examples:
            Input:  Cli = {_IdfcCli: "102601020", _TipCli: "1"}
            Output: Cli = "{102601020, 1}"
            
            Input:  Opr = {_NrCtrt: "50936565", _NrFat: null}
            Output: Opr = "{50936565, null}"
            
            Input:  Opr = {_NrCtrt: "50936565", _NrFat: ""}
            Output: Opr = "{50936565, null}"
        """
        
        field_exprs = []
        
        for field in struct_type.fields:
            field_name = field.name
            field_type = field.dataType
            field_path = f"{struct_col_name}.{field_name}"
            
            # Se o campo é STRUCT aninhado, converte recursivamente
            if isinstance(field_type, StructType):
                nested_expr = self._struct_to_string_expr(field_path, field_type)
                field_exprs.append(nested_expr)
            else:
                # Campo simples: converte para string
                # Se for NULL OU string vazia, usa "null"
                field_expr = when(
                    col(field_path).isNotNull() & (col(field_path).cast("string") != ""),
                    col(field_path).cast("string")
                ).otherwise(lit("null"))
                field_exprs.append(field_expr)
        
        # Se não há campos, retorna NULL
        if len(field_exprs) == 0:
            return lit(None)
        
        # Junta os valores com vírgula e adiciona chaves
        joined = concat_ws(", ", *field_exprs)
        formatted = concat_ws("", lit("{"), joined, lit("}"))
        
        # Só retorna NULL se o STRUCT inteiro for NULL
        return when(col(struct_col_name).isNotNull(), formatted).otherwise(lit(None))

    def _generate_xml(self, dir_processed: str, pgp_file: str, sg_file_prefix: str):
        """
        Processa um arquivo PGP criptografado para gerar um arquivo XML validado.
        Esta função executa as seguintes etapas:
        1. Constrói o caminho completo do arquivo PGP a partir do diretório e nome do arquivo.
        2. Valida o tamanho do arquivo para garantir que não exceda o limite de 50MB.
        3. Descriptografa o arquivo PGP usando a classe `Cryptography`.
        4. Valida a estrutura do arquivo XML gerado contra um esquema XSD (XML Schema Definition).
        5. Retorna o caminho do arquivo XML validado.
        Args:
            dir_processed (str): O diretório onde o arquivo PGP está localizado.
            pgp_file (str): O nome do arquivo PGP criptografado.
            sg_file_prefix (str): O prefixo do arquivo que define a estrutura de dados (ex: 'ACPT103').
        Returns:
            str: O caminho completo para o arquivo XML decriptografado e validado.
        Raises:
            ValueError: Se o arquivo exceder o limite de tamanho, a descriptografia falhar, ou a validação XML falhar.
        """
        path_pgp_file = self.xml_util.build_path(dir_processed, pgp_file)

        logger.info(f"✅ Validando tamanho do arquivo") 
        if not self._validate_file_size(path_pgp_file):
                    raise ValueError("❌ Arquivo excede o limite de 50MB")

        # Descriptografa o arquivo usando Cryptography 
        logger.info(f"✅ Realizando a decriptografia do arquivo pgp e gerando o XML")
        crypto = self.xml_util.Cryptography(self.xml_util, self.xml_util.Parameters.FilePrefix(sg_file_prefix))
        xml_input_path = crypto.decrypt_and_verify(pgp_file)
        xml_input_str = str(xml_input_path)

        logger.info(f"✅ Validando o arquivo XML") 
        if not xml_input_str.endswith('.xml'):
            xml_input_str = f"{xml_input_str}.xml"

        with open(xml_input_str, 'rb') as f:
            xml_bytes = f.read()

        is_valid, message = self.xml_util.validate_xml(xml_bytes, sg_file_prefix)

        if not is_valid:
            logger.error(f"❌ Arquivo {xml_input_str} inválido:\n{message}")
            raise ValueError(f"❌ Arquivo {xml_input_str} inválido:\n{message}")
        
        return xml_input_str
    
    def process_inbound_file(self, sg_file_prefix: str, list_explode: list, root_node: str):

        logger.info(f"▶️ Iniciando processo para o prefixo: {sg_file_prefix}")

        # Recupera configuração
        config_gbds = self.xml_util.get_config(sg_file_prefix)
        logger.info(f"ℹ️ Configurações recuperadas: {len(config_gbds)} GBD(s)")

        list_dir = []

        for gbd_config in config_gbds:
            gbd_name = gbd_config.get("gbd_name", "N/A")

            pgp_input_long_dir_adf = gbd_config["pgp_input_long_dir_adf"]
            pgp_input_long_dir = gbd_config["pgp_input_long_dir"]

            pgp_input_long_dir_adf_date = self.xml_util.build_str_dated_path(pgp_input_long_dir_adf)
            pgp_input_long_dir_date = self.xml_util.build_str_dated_path(pgp_input_long_dir)

            src_rel = self.xml_util.extract_relative_path(pgp_input_long_dir_adf_date)
            dst_rel = self.xml_util.extract_relative_path(pgp_input_long_dir_date)

            logger.info(f"▶️ [{gbd_name}] Preparando cópia | {src_rel} -> {dst_rel}")

            try:
                files = dbutils.fs.ls(pgp_input_long_dir_adf_date)

                # Conta apenas arquivos (ignora diretórios)
                total_files = builtins.sum(
                    1 for f in files
                    if not str(getattr(f, "name", "")).endswith("/")
                )

                logger.info(f"📄 [{gbd_name}] Arquivos encontrados na origem: {total_files}")

                logger.info(f"⏩ [{gbd_name}] Iniciando cópia...")
                dbutils.fs.cp(pgp_input_long_dir_adf_date, pgp_input_long_dir_date, recurse=True)

                logger.info(
                    f"✅ [{gbd_name}] Cópia concluída | "
                    f"{total_files} arquivo(s) | "
                    f"ADF {src_rel} > Databricks {dst_rel}"
                )

                list_dir.append(pgp_input_long_dir_date)

            except Exception as e:
                msg = str(e)

                if "FileNotFoundException" in msg:
                    logger.warning(
                        f"⚠️ [{gbd_name}] Diretório de origem sem arquivos para copiar: {src_rel}"
                    )
                else:
                    logger.exception(
                        f"❌ [{gbd_name}] Falha na cópia | "
                        f"ADF {src_rel} > Databricks {dst_rel}"
                    )
                    raise

        logger.info(
            f"🏁 Processo finalizado para o prefixo: {sg_file_prefix} | "
            f"Diretórios prontos para processamento: {len(list_dir)}"
        )

        for dir_processed in list_dir:
            try:
                # --- lógica de descarte do bastão ---
                initial_files = [item for item in dbutils.fs.ls(dir_processed) if not item.name.endswith('/')]
                if not initial_files:
                    logger.warning(f"⚠️ Nenhum arquivo encontrado no diretório {dir_processed}. Pulando para o próximo.")
                    continue

                files_with_seq = []
                for file_info in initial_files:
                    try:
                        parts = file_info.name.split('_')
                        seq_num = int(parts[4].split('.')[0])
                        files_with_seq.append((seq_num, file_info))
                    except Exception as e:
                        logger.warning(
                            f"⚠️ Não foi possível extrair o sequencial do arquivo {file_info.name}. "
                            f"Ele será incluído no processamento. Erro: {e}"
                        )
                        files_with_seq.append((-1, file_info))
                
                if len(files_with_seq) > 1: # NOVO TRECHO QUE PROCESSA SE HOUVER APENAS 1 ARQUIVO NO DIRETÓRIO
                
                    max_seq = builtins.max(seq for seq, _ in files_with_seq)
                    list_files = [f for seq, f in files_with_seq if seq != max_seq]

                    file_bastao = [f for seq, f in files_with_seq if seq == max_seq]
                    if file_bastao:
                        logger.warning(f"🤚 Arquivo identificado como 'bastão' (maior sequencial: {max_seq}) e será descartado: {file_bastao[0].name}")

                else:
                    # se só houver 1 arquivo, processa ele normalmente
                    list_files = [f for _, f in files_with_seq]
                
                xml_files = []
                processed_dfs = []
            #=================================================================================================================
                for file_processed in list_files:
                    pgp_file = file_processed.name
                    logger.info(f"✅ Recuperando dados do arquivo: {pgp_file}")

                    parts = pgp_file.split('_')
                    self.sequence = parts[4].split('.')[0]
                    self.emissor = parts[1]
                    self.target_cnpj = parts[2]
                    self.batch_number = int(parts[3])
                    self.encrypted_file_path = pgp_file

                    cfgs = self.xml_util.get_config(sg_file_prefix)
                    xsd_dir = cfgs[0]["xsd_path"]

                    try:
                        file_prefix = self.xml_util.Parameters.FilePrefix(sg_file_prefix)
                        self.id_fluxo = self.xml_util.Parameters.IdFluxo.from_file_prefix(file_prefix)
                    except ValueError:
                        logger.warning(f"⚠️ IdFluxo não encontrado para a estrutura {file_prefix}, usando None")
                        self.id_fluxo = None

                    xml_input_str = self._generate_xml(dir_processed, pgp_file, sg_file_prefix)
                    xml_files.append(xml_input_str)

                # PASSO 2: Processa todos os XMLs para DataFrames
                for xml_file in xml_files:
                    df = self._parse_xml_to_dataframe(xml_file, xsd_dir, list_explode, root_node)
                    processed_dfs.append(df)

                # PASSO 3: NOVO - Padroniza as colunas antes do union
                if processed_dfs:
                    # Coleta TODAS as colunas únicas de todos os DataFrames
                    all_columns = set()
                    for df in processed_dfs:
                        all_columns.update(df.columns)
                    
                    # Ordena para consistência
                    all_columns = sorted(list(all_columns))
                    
                    logger.info(f"✅ Padronizando DataFrames com {len(all_columns)} colunas: {all_columns}")
                    
                    # Adiciona colunas faltantes com valor null em cada DataFrame
                    standardized_dfs = []
                    for df in processed_dfs:
                        # Para cada coluna que não existe, adiciona com valor null
                        for col_name in all_columns:
                            if col_name not in df.columns:
                                df = df.withColumn(col_name, lit(None).cast("string"))
                        
                        # Reordena as colunas para garantir a mesma ordem
                        df = df.select(*all_columns)
                        standardized_dfs.append(df)
                    
                    # PASSO 4: Agora sim, faz o union com DataFrames padronizados
                    final_df = reduce(DataFrame.unionAll, standardized_dfs)
                    self._load_to_raw_table(final_df, file_prefix, self.batch_number)

                    # Registra o sucesso no log
                    self._persist_log_info(batch_number=self.batch_number, sequence=self.sequence,
                                        encrypted_file_path=self.encrypted_file_path, emissor=self.emissor,
                                        target_cnpj=self.target_cnpj, id_fluxo=self.id_fluxo, id_processo=1,
                                        status_processo=1, cd_evento=1)
                                        
            except Exception as e:
                logger.error(f"❌ Erro no processamento do diretório {dir_processed}: {e}")
                logger.error(traceback.format_exc())

# COMMAND ----------

# #xml boa vista
# #xml_file = "/Volumes/nie_dev/shared/vl_cadastro_positivo/pyxmlgenerator/input/ACPT113/boavista/xml/2025-12-22/ACPT113_11725176_61856571_20251219_00001.xml"
# #xml spc
# xml_file = "/Volumes/nie_dev/shared/vl_cadastro_positivo/pyxmlgenerator/input/ACPT113/spc/xml/2025-12-22/ACPT113_29341643_61856571_20251126_00001.xml"

# xml_util = XMLGeneratorUtility(spark)
# config = xml_util.load_config(xml_util.Parameters.Tables.CONFIG.value)
# cfgs = xml_util.get_config(XMLGeneratorUtility.Parameters.FilePrefix.FILE_103.value)

# xsd_dir = cfgs[0]["xsd_path"]

# inbound_processor = XMLInboundProcessor(spark)

# # Chama o método que executa todo o fluxo: descriptografia, descompactação, validação e carregamento.
# result = inbound_processor._parse_xml_to_dataframe(xml_file, xsd_dir, list_explode=["Cli"], root_node="EnvoRlcCncd")


# COMMAND ----------

# DBTITLE 1,Execução do processo de inbound
# # Exemplo de Execução do Processo de Inbound
# # Instancia o processador de arquivos de entrada.
# inbound_processor = XMLInboundProcessor(spark)

# # Chama o método que executa todo o fluxo: descriptografia, descompactação, validação e carregamento.
# result = inbound_processor.process_inbound_file(
#      sg_file_prefix="ACPT103",
#      list_explode=["Cli"],
#      root_node="EnvoRlcCncd"
# )

# COMMAND ----------

# DBTITLE 1,Validando o processo de persistência
# %sql
# select * from  nie_dev.sdx_eng_dados.cadpos_acpt103_raw;