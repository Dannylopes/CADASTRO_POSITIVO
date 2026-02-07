# Databricks notebook source
# MAGIC %run ../UTILITY/xml_generator_config

# COMMAND ----------

# MAGIC %run /Repos/NIE/NIE_DATABRICKS/15-LOADER/LIB/loader_constants

# COMMAND ----------

spark = SparkSession.builder.appName("CadastroPositivo").getOrCreate()

# COMMAND ----------

warnings.filterwarnings("ignore", category=CryptographyDeprecationWarning)

# COMMAND ----------

# Configuração do logger para exibir mensagens de log no console
logger = logging.getLogger(__name__)
logging.basicConfig(
  level=logging.INFO,
  format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
  datefmt="%Y-%m-%d %H:%M:%S"
  )

# COMMAND ----------

# DBTITLE 1,tabela de configuração
# MAGIC %sql
# MAGIC --select QT_MAX_ROWS,* from nie_dev.sdx_eng_dados.cadpos_parametros_configuracao;
# MAGIC
# MAGIC -- update nie_dev.sdx_eng_dados.cadpos_parametros_configuracao
# MAGIC -- set QT_MAX_ROWS = 1000
# MAGIC -- where SG_FILE_PREFIX = 'ACPT111';
# MAGIC -- DESCRIBE nie_dev.sdx_eng_dados.cadpos_parametros_configuracao;

# COMMAND ----------

class XMLGeneratorUtility:
    """
    Classe utilitária para geração de XML e recuperação de configurações para processamento.

    Esta classe disponibiliza métodos para:
      - Carregar configurações de uma tabela Spark.
      - Gerar ou recuperar um número único de lote (batch number) utilizando UUID ou uma tabela de controle.
      - Carregar validadores XSD a partir de arquivos definidos na configuração.
      
    Os parâmetros de configuração (por exemplo, prefixos de arquivo e nome da tabela de configuração)
    são definidos através de Enums agrupados na classe aninhada Parameters.
    """
    def __init__(self, spark, config_table=None):
        """
        Inicializa a instância do XMLGeneratorUtility com uma sessão Spark.
        
        :param spark: Instância de SparkSession para operações com dados.
        
        **Exemplo de uso:**
            >>> from pyspark.sql import SparkSession
            >>> spark = SparkSession.builder.appName("Exemplo").getOrCreate()
            >>> xml_util = XMLGeneratorUtility(spark)
        """

        self.spark = spark
        self.config = None
        #self.load_config(self.Parameters.Tables.CONFIG_CRYPTO.value)
        
        # Carrega a configuração automaticamente se a tabela for fornecida
        if config_table:
            self.load_config(config_table)

    def get_config(self, structure: str, cnpj_filter: Optional[Union[int, Enum]] = None) -> list:
        """
        Retorna uma lista de configs para o 'structure' dado, usando
        exatamente o que foi carregado no load_config:
        - os campos de parameters['common']
        - cada um dos targets em parameters['target_cnpj']
        - os detalhes de arquivo em parameters['files'][structure]
        
        Args:
            structure: Código da estrutura do arquivo (ex: 'ACPT109')
            cnpj_filter: (Opcional) Filtro por CNPJ do bureau destino.
                        Pode ser:
                        - XMLGeneratorUtility.Parameters.CNPJ enum
                        - int (valor do enum)
                        Se None, retorna todos os targets da structure.
        
        Returns:
            Lista de configurações filtradas
        
        Raises:
            ValueError: Se a structure não existir ou o cnpj_filter for inválido
        
        Examples:
            # Retorna todos os GBDs
            >>> configs = self.get_config("ACPT109")
            
            # Filtra por Enum
            >>> configs = self.get_config("ACPT109", XMLGeneratorUtility.Parameters.CNPJ.CNPJ_11725176000127)
            
            # Filtra por int
            >>> configs = self.get_config("ACPT109", 2)
        """
        params = self.config["parameters"]

        # Checa se existe a estrutura nos arquivos
        if structure not in params["files"]:
            raise ValueError(f"Configuração não encontrada para: {structure}")

        common       = params["common"]
        file_details = params["files"][structure]
        configs      = []
        
        # Referência ao Enum CNPJ interno
        CNPJ_Enum = XMLGeneratorUtility.Parameters.CNPJ
        
        # Resolve o CNPJ para comparação (se fornecido)
        cnpj_to_match = None
        if cnpj_filter is not None:
            if isinstance(cnpj_filter, CNPJ_Enum):
                # Se for o Enum, usa o método para extrair o CNPJ
                cnpj_to_match = cnpj_filter.get_cnpj_str()
            elif isinstance(cnpj_filter, int):
                # Busca o enum pelo value e extrai o CNPJ
                try:
                    cnpj_enum = CNPJ_Enum.from_value(cnpj_filter)
                    cnpj_to_match = cnpj_enum.get_cnpj_str()
                except ValueError:
                    raise ValueError(f"Valor de CNPJ não encontrado no Enum: {cnpj_filter}")
            else:
                raise TypeError(f"cnpj_filter deve ser XMLGeneratorUtility.Parameters.CNPJ ou int, recebido: {type(cnpj_filter)}")

        # Filtra somente os targets cujo prefixo bate com o structure
        for tgt in params["target_cnpj"]:
            if tgt.get("file_prefix") != structure:
                continue
            
            # Filtro adicional por CNPJ (se especificado)
            if cnpj_to_match is not None and tgt.get("cnpj") != cnpj_to_match:
                continue
                
            # Monta o cfg unindo common + tgt + file_details
            cfg = {
                # common
                "source_cnpj":        common["source_cnpj"],
                "source_pub_key":     common["source_pub_key"],
                "source_pvt_key":     common["source_pvt_key"],
                "source_pwd_pvt_key": common["source_pwd_pvt_key"],
                # tudo que veio em target_cnpj (incluindo file_prefix)
                **tgt,
                # detalhes do arquivo (xsd, max_rows, etc)
                **file_details
            }
            configs.append(cfg)

        return configs

    class TableManager:

        """
        Classe para gerenciar tabelas Spark
        - cria tabelas se elas não existirem, ainda em desenvolvimento
        - no ajuste de arquitetura medalhao
        """
    
    class Cryptography:
        """
        Classe para lidar com criptografia PGP: obtém chaves de configuração,   
        assina e criptografa os arquivos de entrada.
        """
        def __init__(self, parent: "XMLGeneratorUtility", prefix):
            # guarda referência ao XMLGeneratorUtility que carregou o config
            self.parent = parent  
            # replica spark e config
            self.spark  = parent.spark    
            self.config = parent.config
            # armazena o prefixo (ACPT111, ACPT107, etc)
            self.prefix = prefix

        def _get_gbd_name_from_filename(self, filename: str) -> str:
            """
            Dado um nome de arquivo como
            ACPT107_33333333_11111111_20210103_00001.xml
            retorna o gbd_name correspondente (ex: "SERASA", "QUOD" etc).
            """
            # remove extensão e separa pelas partes
            base = Path(filename).stem
            parts = base.split("_")
            if len(parts) < 5:
                raise ValueError(f"Filename inválido: {filename!r}")

            emitter8, recipient8 = parts[1], parts[2]

            # procura em target_cnpj
            for tgt in self.config["parameters"]["target_cnpj"]:
                full = str(tgt["cnpj"])  # ex: "62173620000180"
                if full.startswith(emitter8) or full.startswith(recipient8):
                    return tgt["gbd_name"]

            raise KeyError(f"❌ GBD não encontrado para '{filename}'")

        def _validate_and_clean_pgp_key(self, key_data: str, key_type: str) -> str:
            """
            Valida e limpa dados de chave PGP, corrigindo formatação e removendo armor headers
            como 'Version:' e 'Comment:' entre o BEGIN e o payload base64. Mantém comportamento
            anterior (headers/footers corretos, reflow para 64 colunas, newline final).
            """
            if not key_data:
                raise ValueError(f"Chave {key_type} está vazia")

            # Normaliza whitespace e quebras de linha
            s = key_data.strip()
            s = re.sub(r'\r\n?|\u000d', '\n', s)  # CRLF/CR -> LF

            # Determina headers/footers esperados
            if key_type == "private":
                header = "-----BEGIN PGP PRIVATE KEY BLOCK-----"
                footer = "-----END PGP PRIVATE KEY BLOCK-----"
            else:  # public
                header = "-----BEGIN PGP PUBLIC KEY BLOCK-----"
                footer = "-----END PGP PUBLIC KEY BLOCK-----"

            # Tolera ruído antes/depois: recorta do header ao footer
            h_idx = s.find(header)
            if h_idx == -1:
                raise ValueError(f"Chave {key_type} não tem header correto")
            f_idx = s.find(footer, h_idx)
            if f_idx == -1:
                raise ValueError(f"Chave {key_type} não tem footer correto")

            body = s[h_idx + len(header):f_idx]

            # Quebra em linhas para processar armor headers e payload
            lines = body.split('\n')

            payload_parts = []
            checksum = None
            seen_payload = False

            # Regex utilitários
            only_b64_eq_ws = re.compile(r'^[A-Za-z0-9+/=\s]+$')
            find_b64_run   = re.compile(r'[A-Za-z0-9+/]{16,}')  # heurística p/ início do payload
            # checksum pode vir em linha própria (=xxxx) OU grudado ao fim da linha do payload com espaço
            inline_crc_re  = re.compile(r'^(.*?)(?:\s|^)=([A-Za-z0-9+/]{4})\s*$')

            for raw_line in lines:
                line = raw_line.strip()
                if not line:
                    # pula linhas em branco antes/entre blocos
                    continue

                if not seen_payload:
                    # Remoção de armor headers (Version:, Comment:, Hash:, MessageID:, etc.)
                    # Porém alguns casos têm base64 após o header na mesma linha.
                    if ':' in line:
                        # Tenta detectar se existe um "run" base64 longo na própria linha após o header
                        # Ex.: "Version: ...  mQENBG..." / "Comment: ...  xsBNBG..."
                        # Procura a primeira sequência base64 longa na linha (após dois pontos, se houver)
                        # e inicia o payload a partir daí.
                        # Considera tudo após o último ':' da linha.
                        after_colon = line.rsplit(':', 1)[-1]
                        m = find_b64_run.search(after_colon)
                        if m:
                            seen_payload = True
                            tail = after_colon[m.start():]
                            # Se houver checksum inline no final, separa
                            m_crc = inline_crc_re.match(tail.strip())
                            if m_crc:
                                tail, crc = m_crc.group(1), m_crc.group(2)
                                checksum = '=' + crc
                            # Remove qualquer caractere que não pertença ao alfabeto base64/=
                            tail = re.sub(r'[^A-Za-z0-9+/=]', '', tail)
                            if tail:
                                payload_parts.append(tail)
                        # Caso contrário, é só um armor header -> ignora
                        continue

                    # Linha sem ":" — pode já ser payload (com ou sem espaços)
                    compact = line.replace(' ', '')
                    if only_b64_eq_ws.match(line) and find_b64_run.search(compact):
                        seen_payload = True
                        # Se houver checksum inline nessa mesma linha, separa
                        m_crc = inline_crc_re.match(line)
                        if m_crc:
                            left, crc = m_crc.group(1), m_crc.group(2)
                            checksum = '=' + crc
                            line = left
                        chunk = re.sub(r'[^A-Za-z0-9+/=]', '', line)
                        if chunk:
                            payload_parts.append(chunk)
                    # Caso não pareça payload ainda, continua procurando
                    continue

                # Já iniciamos o payload:
                # Se esta linha é apenas o checksum (=xxxx), guarda e segue
                if line.startswith('=') and re.match(r'^=[A-Za-z0-9+/]{4}\s*$', line):
                    checksum = '=' + line[1:5]
                    continue

                # Se o checksum vier colado ao fim da linha do payload, separa
                m_crc = inline_crc_re.match(line)
                if m_crc:
                    left, crc = m_crc.group(1), m_crc.group(2)
                    checksum = '=' + crc
                    line = left

                # Ignora qualquer linha "estranha" com dois-pontos que apareça depois (defensivo)
                if ':' in line:
                    continue

                # Mantém apenas base64/=
                chunk = re.sub(r'[^A-Za-z0-9+/=]', '', line)
                if chunk:
                    payload_parts.append(chunk)

            # Concatena payload e remove espaços/brancos
            payload = ''.join(payload_parts)
            payload = re.sub(r'\s+', '', payload)

            if not payload:
                # Mensagem alinhada ao seu fluxo atual
                raise ValueError("Conteúdo base64 da chave não encontrado")

            # Reflow em linhas de 64 colunas (padrão PGP)
            base64_lines = [payload[i:i+64] for i in range(0, len(payload), 64)]

            # -------------------Reconstrói a chave-----------------------
            out = header + '\n\n'  # linha em branco após header
            if base64_lines:
                out += '\n'.join(base64_lines) + '\n'
            if checksum:
                out += checksum + '\n'
            out += footer + '\n'

            # Garante newline final
            if not out.endswith('\n'):
                out += '\n'

            return out

        def encrypt_and_sign(self, xml_filename: str):
            """
            FLUXO: Fonte → GBD
            1) Assina com chave privada da FONTE
            2) Criptografa com chave pública do GBD
            
            A FONTE possui apenas:
            - Sua própria chave privada (para assinar)
            - A chave pública do GBD (para criptografar)
            """                      
            try:

                logger.info(f">>>> Inicio do encrypt_and_sign <<<<")

                # 1) Descobre o GBD e normaliza o sufixo
                gbd_name = self._get_gbd_name_from_filename(xml_filename)

                # 2) Pega todas as configs para este prefixo
                configs = self.parent.get_config(self.prefix)

                # config_path = "/Volumes/nie_dev/shared/vl_cadastro_positivo/pyxmlgenerator/config/get_config.json"
                # with open(config_path, 'w') as config_file:
                #     json.dump(configs, config_file)

                # 3) Filtra a config cujo gbd_name bate
                cfg = next((cfg for cfg in configs if cfg["gbd_name"] == gbd_name), None)
                if not cfg:
                    raise ValueError(f"❌ Configuração não encontrada para GBD: {gbd_name}")

                # 4) Usa os diretórios PGP configurados
                #zip_output_dir = cfg["zip_output_long_dir"]
                xml_output_dir = cfg["xml_output_long_dir"]
                pgp_output_dir = cfg["pgp_output_long_dir"]
                pgp_output_dir_adf = cfg["pgp_output_long_dir_adf"]
                
                #zip_output_path = self.parent.build_dated_path(zip_output_dir, zip_filename)
                xml_output_path = self.parent.build_dated_path(xml_output_dir, xml_filename)
                pgp_output_path = self.parent.build_dated_path(pgp_output_dir, xml_filename)
                pgp_output_path_adf = self.parent.build_dated_path(pgp_output_dir_adf, xml_filename)

                # Valida se o arquivo ZIP existe
                if not xml_output_path.exists():
                    raise FileNotFoundError(f"❌ Arquivo não encontrado: {xml_output_path}")
                
                logger.info(f"✅ Arquivo XML encontrado: {xml_output_path}")
                
                # Carrega chaves e senha do key vault
                fonte_prv_key = dbutils.secrets.get("key-vault-secrets", cfg["source_pvt_key"])
                fonte_pwd_key = dbutils.secrets.get("key-vault-secrets", cfg["source_pwd_pvt_key"])
                gbd_pub_key = dbutils.secrets.get("key-vault-secrets", cfg["gbd_pub_key"])

                # Valida se as chaves foram carregadas
                if not fonte_prv_key:
                    logger.error(f"❌ Chave privada da fonte não encontrada na secret key: {cfg['source_pvt_key']}")
                    raise ValueError(f"❌ Chave privada da fonte não encontrada na secret key: {cfg['source_pvt_key']}")
                if not gbd_pub_key:
                    logger.error(f"❌ Chave pública do GBD não encontrada na secret key: {cfg['gbd_pub_key']}")
                    raise ValueError(f"❌ Chave pública do GBD não encontrada na secret key: {cfg['gbd_pub_key']}")
                if not fonte_pwd_key:
                    logger.error(f"❌ Senha da chave privada não encontrada na secret key: {cfg['source_pwd_pvt_key']}")
                    raise ValueError(f"❌ Senha da chave privada não encontrada na secret key: {cfg['source_pwd_pvt_key']}")
                
                logger.info(f"✅ Secret carregada com sucesso: {cfg['gbd_pub_key']}")
                logger.info(f"✅ Secret carregada com sucesso: {cfg['source_pwd_pvt_key']}")
                logger.info(f"✅ Secret carregada com sucesso: {cfg['source_pvt_key']}")

                # Valida e limpa as chaves
                fonte_prv_blob = self._validate_and_clean_pgp_key(fonte_prv_key, "private")
                gbd_pub_blob = self._validate_and_clean_pgp_key(gbd_pub_key, "public")

                # Cria diretório temporário para o GPG home (keyring isolado)
                gpg_home = tempfile.mkdtemp()
                
                try:
                    # Inicializa GPG com keyring temporário
                    logger.info(f"⏳ Inicializando GPG com keyring temporário")
                    gpg = gnupg.GPG(gnupghome=gpg_home)
                    gpg.encoding = 'utf-8'
                    logger.info(f"✅ GPG com keyring temporário inicializado com sucesso")

                    # Importa chave privada da FONTE
                    logger.info(f"⏳🔑 Importando chave privada da fonte: {cfg['source_pvt_key']}")
                    fonte_prv_result = gpg.import_keys(fonte_prv_blob)
                    if not fonte_prv_result.fingerprints:
                        raise ValueError(f"❌ Falha ao importar chave privada da fonte: {fonte_prv_result.results}")
                    logger.info(f"✅ Chave privada da fonte importada com sucesso")

                    fonte_fingerprint = fonte_prv_result.fingerprints[0]

                    # Importa chave pública do GBD
                    logger.info(f"⏳🔑 Importando chave publica do {gbd_name}: {cfg['gbd_pub_key']}")
                    gbd_pub_result = gpg.import_keys(gbd_pub_blob)
                    if not gbd_pub_result.fingerprints:
                        raise ValueError(f"❌ Falha ao importar chave pública do GBD: {gbd_pub_result.results}")
                    logger.info(f"✅ Chave publica da fonte importada com sucesso")
                    
                    gbd_fingerprint = gbd_pub_result.fingerprints[0]

                    # Define confiança para evitar avisos por estar utilizando diretorio temporario
                    gpg.trust_keys(fonte_fingerprint, 'TRUST_ULTIMATE')
                    gpg.trust_keys(gbd_fingerprint, 'TRUST_ULTIMATE')

                    # DIAGNÓSTICO: Lista as chaves importadas para debug
                    logger.info("🔍 Chaves privadas disponíveis:")
                    private_keys = gpg.list_keys(True)  # True = chaves privadas
                    for key in private_keys:
                        logger.info(f"   - ID: {key['keyid']}, Fingerprint: {key['fingerprint']}")
                    
                    logger.info("🔍 Chaves públicas disponíveis:")
                    public_keys = gpg.list_keys(False)  # False = chaves públicas
                    for key in public_keys:
                        logger.info(f"   - ID: {key['keyid']}, Fingerprint: {key['fingerprint']}")

                    # Lê o arquivo XML como bytes
                    logger.info("⏳ Iniciando leitura do arquivo XML")
                    input_data = xml_output_path.read_bytes()

                    file_size_bytes = len(input_data)
                    file_size_mb = file_size_bytes / (1024 * 1024)
                    logger.info(f"✅ Arquivo XML lido com sucesso | Tamanho: {file_size_bytes} bytes ({file_size_mb:.2f} MB)")

                    # Executa criptografia e assinatura
                    logger.info(f"⏳ Iniciando criptografia do arquivo XML (gpg.decrypt)")
                    encrypted_data = gpg.encrypt(
                        input_data,
                        recipients=[gbd_fingerprint],    # Criptografa PARA o GBD
                        sign=fonte_fingerprint,          # Assina COM a chave da FONTE
                        passphrase=fonte_pwd_key,        # Senha da chave privada da FONTE
                        armor=False  # Saída em formato binário (.pgp)
                    )

                    # Verifica se a criptografia foi bem-sucedida
                    if not encrypted_data.ok:
                        error_msg = f"❌ Erro na criptografia/assinatura: {encrypted_data.status}"
                        if encrypted_data.stderr:
                            error_msg += f"\nDetalhes: {encrypted_data.stderr}"

                        # DIAGNÓSTICO ADICIONAL: Mostra informações sobre o erro
                        logger.error(f"Status da descriptografia: {encrypted_data.status}")
                        logger.error(f"Stderr: {encrypted_data.stderr}")

                        raise RuntimeError(error_msg)
                    
                    logger.info(f"✅ Arquivo XML {xml_filename} criptografado com sucesso")

                    # Salva o arquivo .pgp
                    # Remove a extensão
                    pgp_output_path = pgp_output_path.with_suffix("")
                    
                    # Garante que o diretório de saída existe
                    pgp_output_path.parent.mkdir(parents=True, exist_ok=True)
                    
                    # Escreve o arquivo criptografado
                    logger.info(f"⏳ Iniciando escrita do arquivo PGP (pgp_output_path.write_bytes)")
                    pgp_output_path.write_bytes(encrypted_data.data)
                    logger.info(f"✅ Arquivo PGP salvo com sucesso no diretorio do Databricks: {pgp_output_path}")
                    #Escreve o arquivo criptografado no diretório do ADF
                    logger.info(f"⏳ Iniciando escrita do arquivo PGP no diretorio do ADF (pgp_output_path_adf.write_bytes)")
                    pgp_output_path_adf = pgp_output_path_adf.with_suffix("")
                    pgp_output_path_adf.parent.mkdir(parents=True, exist_ok=True)
                    pgp_output_path_adf.write_bytes(encrypted_data.data)
                    logger.info(f"✅ Arquivo PGP salvo com sucesso no diretorio do ADF: {pgp_output_path_adf}")

                    #print(f"✅ Criptografia concluída: {zip_output_path.name} → {pgp_output_path.name}")
                    #logger.info(f"----🗜️ ZIP salvo em: {self.xml_util.extract_relative_path(str(zip_path))}")

                    return pgp_output_path 

                finally:
                    # Limpa o diretório temporário do GPG
                    try:
                        shutil.rmtree(gpg_home)
                        logger.info(f">>>> Fim do encrypt_and_sign <<<<")
                    except Exception as cleanup_error:
                        logger.exception(f"❌ Aviso: Falha na limpeza do diretório temporário: {cleanup_error}")

            except FileNotFoundError as e:
                logger.exception(f"❌ Arquivo não encontrado: {e}")
                raise
            except ValueError as e:
                logger.exception(f"❌ Erro de configuração: {e}")
                raise
            except RuntimeError as e:
                logger.exception(f"❌ Erro na criptografia: {e}")
                raise
            except Exception as e:
                logger.exception(f"❌ Erro inesperado durante criptografia/assinatura: {e}")
                raise

        def encrypt_and_sign_debug_keys(self, xml_filename: str):
            """
            FLUXO: Fonte → GBD
            1) Assina com chave privada da FONTE
            2) Criptografa com chave pública do GBD
            
            A FONTE possui apenas:
            - Sua própria chave privada (para assinar)
            - A chave pública do GBD (para criptografar)
            """                      
            try:
                # 1) Descobre o GBD e normaliza o sufixo
                gbd_name = self._get_gbd_name_from_filename(xml_filename)

                # 2) Pega todas as configs para este prefixo
                configs = self.parent.get_config(self.prefix)

                config_path = "/Volumes/nie_dev/shared/vl_cadastro_positivo/pyxmlgenerator/config/get_config.json"
                with open(config_path, 'w') as config_file:
                    json.dump(configs, config_file)

                # 3) Filtra a config cujo gbd_name bate
                cfg = next((cfg for cfg in configs if cfg["gbd_name"] == gbd_name), None)
                if not cfg:
                    raise ValueError(f"Configuração não encontrada para GBD: {gbd_name}")

                # 4) Usa os diretórios PGP configurados
                xml_output_dir = cfg["xml_output_long_dir"]
                pgp_output_dir = cfg["pgp_output_long_dir"]
                pgp_output_dir_adf = cfg["pgp_output_long_dir_adf"]
                
                xml_output_path = self.parent.build_dated_path(xml_output_dir, xml_filename)
                pgp_output_path = self.parent.build_dated_path(pgp_output_dir, xml_filename)
                pgp_output_path_adf = self.parent.build_dated_path(pgp_output_dir_adf, xml_filename)

                # Valida se o arquivo XML existe
                if not xml_output_path.exists():
                    raise FileNotFoundError(f"Arquivo não encontrado: {xml_output_path}")
                
                print(f"�� DEBUG: Processando arquivo para criptografia: {xml_filename}")
                print(f"📁 Caminho XML: {xml_output_path}")
                print(f"📁 Caminho PGP: {pgp_output_path}")
                
                # Carrega chaves e senha do key vault
                fonte_prv_key = dbutils.secrets.get("key-vault-secrets", cfg["source_pvt_key"])
                fonte_pwd_key = dbutils.secrets.get("key-vault-secrets", cfg["source_pwd_pvt_key"])
                gbd_pub_key = dbutils.secrets.get("key-vault-secrets", cfg["gbd_pub_key"])

                # Valida se as chaves foram carregadas
                if not fonte_prv_key:
                    raise ValueError(f"Chave privada da fonte não encontrada no key vault: {cfg['source_pvt_key']}")
                if not gbd_pub_key:
                    raise ValueError(f"Chave pública do GBD não encontrada no key vault: {cfg['gbd_pub_key']}")
                if not fonte_pwd_key:
                    raise ValueError(f"Senha da chave privada não encontrada no key vault: {cfg['source_pwd_pvt_key']}")
                
                print(f"✅ Chaves carregadas do key vault com sucesso")
                
                # Valida e limpa as chaves
                fonte_prv_blob = self._validate_and_clean_pgp_key(fonte_prv_key, "private")
                gbd_pub_blob = self._validate_and_clean_pgp_key(gbd_pub_key, "public")

                print(f"✅ Chaves validadas e limpas")

                # Cria diretório temporário para o GPG home (keyring isolado)
                gpg_home = tempfile.mkdtemp()
                
                try:
                    print(f"🔧 Inicializando GPG em: {gpg_home}")
                    
                    # Inicializa GPG com keyring temporário
                    gpg = gnupg.GPG(gnupghome=gpg_home, verbose=True)  # Ativar verbose para debug
                    gpg.encoding = 'utf-8'

                    # 🔍 DEBUG: Versão do GPG
                    try:
                        print(f"📊 Versão do GPG: {gpg.version}")
                    except Exception as e:
                        print(f"⚠️  Não foi possível obter versão do GPG: {e}")

                    # Mapeia códigos de problema (definido aqui para evitar erro de escopo)
                    problem_descriptions = {
                        '0': 'Other failure',
                        '1': 'No valid key found',
                        '2': 'Invalid key format',
                        '3': 'Key already exists',
                        '4': 'Key not found',
                        '5': 'Invalid signature',
                        '6': 'Invalid passphrase',
                        '7': 'No secret key',
                        '8': 'No public key',
                        '9': 'Key expired',
                        '10': 'Key revoked',
                        '11': 'Key not trusted',
                        '12': 'Key not valid',
                        '13': 'Key not found in keyring',
                        '14': 'Key not available',
                        '15': 'Key not suitable',
                        '16': 'Key not enabled',
                        '17': 'Key not available for signing',
                        '18': 'Key not available for encryption',
                        '19': 'Key not available for authentication',
                        '20': 'Key not available for certification'
                    }

                    # Importa chave privada da FONTE
                    print(f"📥 DEBUG: Importando chave privada da FONTE...")
                    print(f"   Tamanho da chave: {len(fonte_prv_blob)} caracteres")
                    print(f"   Primeiros 100 chars: {fonte_prv_blob[:100]}...")
                    
                    fonte_prv_result = gpg.import_keys(fonte_prv_blob)
                    
                    print(f"�� RESULTADO DA IMPORTAÇÃO DA CHAVE PRIVADA DA FONTE:")
                    print(f"   Fingerprints: {fonte_prv_result.fingerprints}")
                    print(f"   Results: {fonte_prv_result.results}")
                    print(f"   Count: {fonte_prv_result.count}")
                    
                    if not fonte_prv_result.fingerprints:
                        print(f"❌ FALHA na importação da chave privada da FONTE!")
                        print(f"   Analisando detalhes da falha...")
                        
                        # Debug detalhado da falha
                        for result in fonte_prv_result.results:
                            if 'problem' in result:
                                problem_code = result['problem']
                                print(f"   �� Código do problema: {problem_code}")
                                print(f"   �� Texto: {result.get('text', 'N/A')}")
                                
                                if problem_code in problem_descriptions:
                                    print(f"   📖 Descrição: {problem_descriptions[problem_code]}")
                        
                        raise ValueError(f"❌ Falha ao importar chave privada da fonte: {fonte_prv_result.results}")
                    
                    fonte_fingerprint = fonte_prv_result.fingerprints[0]
                    print(f"✅ Chave privada da FONTE importada: {fonte_fingerprint}")

                    # Importa chave pública do GBD
                    print(f"📥 DEBUG: Importando chave pública do GBD...")
                    print(f"   Tamanho da chave: {len(gbd_pub_blob)} caracteres")
                    print(f"   Primeiros 100 chars: {gbd_pub_blob[:100]}...")
                    
                    # 🔍 NOVO: Debug da chave problemática
                    print(f"   🔍 Analisando chave do GBD...")
                    print(f"   🔍 Verificando se há caracteres inválidos...")
                    
                    # Verifica caracteres problemáticos
                    invalid_chars = []
                    for i, char in enumerate(gbd_pub_blob):
                        if ord(char) < 32 and char not in '\n\r\t':
                            invalid_chars.append(f"pos {i}: {repr(char)} (ord {ord(char)})")
                        elif char == '\x00':
                            invalid_chars.append(f"pos {i}: null byte")
                    
                    if invalid_chars:
                        print(f"   ⚠️  CARACTERES INVÁLIDOS ENCONTRADOS:")
                        for invalid in invalid_chars[:10]:  # Mostra apenas os primeiros 10
                            print(f"      {invalid}")
                        if len(invalid_chars) > 10:
                            print(f"      ... e mais {len(invalid_chars) - 10} caracteres inválidos")
                    
                    gbd_pub_result = gpg.import_keys(gbd_pub_blob)
                    
                    print(f"�� RESULTADO DA IMPORTAÇÃO DA CHAVE PÚBLICA DO GBD:")
                    print(f"   Fingerprints: {gbd_pub_result.fingerprints}")
                    print(f"   Results: {gbd_pub_result.results}")
                    print(f"   Count: {gbd_pub_result.count}")
                    
                    if not gbd_pub_result.fingerprints:
                        print(f"❌ FALHA na importação da chave pública do GBD!")
                        print(f"   Analisando detalhes da falha...")
                        
                        # Debug detalhado da falha
                        for result in gbd_pub_result.results:
                            if 'problem' in result:
                                problem_code = result['problem']
                                print(f"   �� Código do problema: {problem_code}")
                                print(f"   �� Texto: {result.get('text', 'N/A')}")
                                
                                if problem_code in problem_descriptions:
                                    print(f"   📖 Descrição: {problem_descriptions[problem_code]}")
                        
                        # �� NOVO: Sugestões de correção
                        print(f"\n�� SUGESTÕES DE CORREÇÃO:")
                        print(f"   1. Verifique se a chave não foi corrompida durante transferência")
                        print(f"   2. Tente re-exportar a chave do sistema original")
                        print(f"   3. Verifique se há caracteres especiais ou encoding incorreto")
                        print(f"   4. A chave pode ter sido salva com encoding diferente (UTF-8 vs ASCII)")
                        
                        raise ValueError(f"❌ Falha ao importar chave pública do GBD: {gbd_pub_result.results}")
                    
                    gbd_fingerprint = gbd_pub_result.fingerprints[0]
                    print(f"✅ Chave pública do GBD importada: {gbd_fingerprint}")

                    # 🔑 DEBUG: Mostra fingerprints para debug
                    print(f"\n🔑 FINGERPRINTS DAS CHAVES:")
                    print(f"   Chave privada da FONTE: {fonte_fingerprint}")
                    print(f"   Chave pública do GBD:   {gbd_fingerprint}")
                    print(f"\n📋 COMPARAÇÃO COM FINGERPRINTS ESPERADOS:")
                    print(f"   Fonte esperado: 7CAD43EFDC656E8C852BA696433E598C879B7498")
                    print(f"   GBD esperado:   F654AE16023552D1A053909F9B7C5405F7CCE91C")

                    # ⚠️ DEBUG: Verifica compatibilidade
                    expected_fonte_fingerprint = "7CAD43EFDC656E8C852BA696433E598C879B7498"
                    expected_gbd_fingerprint = "F654AE16023552D1A053909F9B7C5405F7CCE91C"

                    fingerprints_match = True
                    
                    if fonte_fingerprint != expected_fonte_fingerprint:
                        print(f"\n⚠️  ATENÇÃO: Fingerprint da chave privada da FONTE não confere!")
                        print(f"   Esperado: {expected_fonte_fingerprint}")
                        print(f"   Encontrado: {fonte_fingerprint}")
                        fingerprints_match = False

                    if gbd_fingerprint != expected_gbd_fingerprint:
                        print(f"\n⚠️  ATENÇÃO: Fingerprint da chave pública do GBD não confere!")
                        print(f"   Esperado: {expected_gbd_fingerprint}")
                        print(f"   Encontrado: {gbd_fingerprint}")
                        fingerprints_match = False

                    if fingerprints_match:
                        print(f"\n✅ Todos os fingerprints conferem!")

                    # DEBUG: Lista todas as chaves importadas para debug
                    print(f"\n📋 CHAVES IMPORTADAS NO KEYRING:")
                    try:
                        keys = gpg.list_keys()
                        for key in keys:
                            print(f"   - {key['fingerprint']} ({key['uids'][0] if key['uids'] else 'N/A'})")
                    except Exception as e:
                        print(f"⚠️  Não foi possível listar chaves: {e}")

                    # Define confiança para evitar avisos por estar utilizando diretorio temporario
                    gpg.trust_keys(fonte_fingerprint, 'TRUST_ULTIMATE')
                    gpg.trust_keys(gbd_fingerprint, 'TRUST_ULTIMATE')
                    print(f"✅ Confiança definida para as chaves")

                    # Lê o arquivo XML como bytes
                    print(f"📖 Lendo arquivo XML...")
                    input_data = xml_output_path.read_bytes()
                    print(f"✅ Arquivo XML lido: {len(input_data)} bytes")

                    # Executa criptografia e assinatura
                    print(f"\n🔐 INICIANDO CRIPTOGRAFIA E ASSINATURA...")
                    print(f"   Assinando com chave privada da FONTE: {fonte_fingerprint}")
                    print(f"   Criptografando com chave pública do GBD: {gbd_fingerprint}")
                    
                    encrypted_data = gpg.encrypt(
                        input_data,
                        recipients=[gbd_fingerprint],    # Criptografa PARA o GBD
                        sign=fonte_fingerprint,          # Assina COM a chave da FONTE
                        passphrase=fonte_pwd_key,        # Senha da chave privada da FONTE
                        armor=False  # Saída em formato binário (.pgp)
                    )

                    # Verifica se a criptografia foi bem-sucedida
                    if not encrypted_data.ok:
                        error_msg = f"❌ Erro na criptografia/assinatura: {encrypted_data.status}"
                        if encrypted_data.stderr:
                            error_msg += f"\nDetalhes: {encrypted_data.stderr}"
                        raise RuntimeError(error_msg)

                    print(f"✅ Criptografia e assinatura concluídas com sucesso!")

                    # DEBUG: Informações detalhadas da assinatura
                    print(f"\n🔍 VERIFICANDO ASSINATURA INCLUÍDA...")
                    
                    if encrypted_data.signature_id:
                        print(f"✅ Assinatura incluída no arquivo criptografado!")
                        print(f"   ID da assinatura: {encrypted_data.signature_id}")
                        print(f"   Fingerprint da chave que assinou: {encrypted_data.signature_id}")
                    else:
                        print(f"⚠️  Nenhuma assinatura foi incluída!")
                        print(f"   Possível causa: Problema com a chave privada da FONTE")

                    # Salva o arquivo .pgp
                    # Remove a extensão e adiciona .pgp
                    pgp_output_path = pgp_output_path.with_suffix("")
                    
                    # Garante que o diretório de saída existe
                    pgp_output_path.parent.mkdir(parents=True, exist_ok=True)
                    
                    # Escreve o arquivo criptografado
                    pgp_output_path.write_bytes(encrypted_data.data)

                    # Escreve o arquivo criptografado no diretório do ADF
                    pgp_output_path_adf = pgp_output_path_adf.with_suffix("")
                    pgp_output_path_adf.parent.mkdir(parents=True, exist_ok=True)
                    pgp_output_path_adf.write_bytes(encrypted_data.data)
                    
                    print(f"\n📝 RESULTADO FINAL:")
                    print(f"   Arquivo XML criptografado e assinado com sucesso!")
                    print(f"   PGP salvo em: {pgp_output_path.name}")
                    print(f"   Tamanho do arquivo PGP: {len(encrypted_data.data)} bytes")
                    
                    return pgp_output_path 

                finally:
                    # Limpa o diretório temporário do GPG
                    try:
                        shutil.rmtree(gpg_home)
                        print(f"🧹 Diretório temporário GPG limpo: {gpg_home}")
                    except Exception as cleanup_error:
                        print(f"⚠️  Aviso: Falha na limpeza do diretório temporário: {cleanup_error}")

            except FileNotFoundError as e:
                print(f"❌ Arquivo não encontrado: {e}")
                raise
            except ValueError as e:
                print(f"❌ Erro de configuração: {e}")
                raise
            except RuntimeError as e:
                print(f"❌ Erro na criptografia: {e}")
                raise
            except Exception as e:
                print(f"❌ Erro inesperado durante criptografia/assinatura: {e}")
                raise

        def decrypt_and_verify(self, pgp_filename: str):
            """
            FLUXO: GBD recebe de FONTE
            1) Descriptografa com chave privada do GBD
            2) Verifica assinatura com chave pública da FONTE
            
            O GBD possui apenas:
            - Sua própria chave privada (para descriptografar)
            - A chave pública da FONTE (para verificar assinatura)
            """
            try:

                logger.info(f">>>> Inicio do decrypt_and_verify <<<<")

                # 1) Descobre o GBD e normaliza o sufixo
                gbd_name = self._get_gbd_name_from_filename(pgp_filename)

                # 2) Pega todas as configs para este prefixo
                configs = self.parent.get_config(self.prefix)

                # 3) Filtra a config cujo gbd_name bate
                cfg = next((cfg for cfg in configs if cfg["gbd_name"] == gbd_name), None)
                if not cfg:
                    raise ValueError(f"❌ Configuração não encontrada para GBD: {gbd_name}")

                # 4) Usa os diretórios configurados
                xml_input_dir = cfg["xml_input_long_dir"]
                pgp_input_dir = cfg["pgp_input_long_dir"]
                
                pgp_input_path = self.parent.build_dated_path(pgp_input_dir, pgp_filename)
                xml_input_path = self.parent.build_dated_path(xml_input_dir, pgp_filename)

                # Valida se o arquivo PGP existe
                if not pgp_input_path.exists():
                    raise FileNotFoundError(f"❌ Arquivo PGP não encontrado: {pgp_input_path}")
                
                logger.info(f"✅ Arquivo PGP encontrado: {pgp_input_path}")
                
                # Carrega chaves e senha do key vault
                # CORREÇÃO: Nomenclatura mais clara das variáveis
                gbd_private_key = dbutils.secrets.get("key-vault-secrets", cfg["source_pvt_key"])
                gbd_private_key_password = dbutils.secrets.get("key-vault-secrets", cfg["source_pwd_pvt_key"])
                fonte_public_key = dbutils.secrets.get("key-vault-secrets", cfg["gbd_pub_key"])
                
                # Valida se as chaves foram carregadas
                if not gbd_private_key:
                    logger.error(f"❌ Chave privada do GBD não encontrada na secret: {cfg['source_pvt_key']}")
                    raise ValueError(f"❌ Chave privada do GBD não encontrada na secret: {cfg['source_pvt_key']}")
                if not fonte_public_key:
                    logger.error(f"❌ Chave pública da fonte não encontrada na secret: {cfg['gbd_pub_key']}")
                    raise ValueError(f"❌ Chave pública da fonte não encontrada na secret: {cfg['gbd_pub_key']}")
                if not gbd_private_key_password:
                    logger.error(f"❌ Senha da chave privada não encontrada na secret: {cfg['source_pwd_pvt_key']}")
                    raise ValueError(f"❌ Senha da chave privada não encontrada na secret: {cfg['source_pwd_pvt_key']}")

                logger.info(f"✅ Chave pública da fonte carregada: {cfg['gbd_pub_key']}")
                logger.info(f"✅ Senha da chave privada carregada: {cfg['source_pwd_pvt_key']}")
                logger.info(f"✅ Chave privada do GBD carregada: {cfg['source_pvt_key']}")

                # Valida e limpa as chaves
                gbd_private_blob = self._validate_and_clean_pgp_key(gbd_private_key, "private")
                fonte_public_blob = self._validate_and_clean_pgp_key(fonte_public_key, "public")

                # Cria diretório temporário para o GPG home (keyring isolado)
                gpg_home = tempfile.mkdtemp()
                
                try:
                    # Inicializa GPG com keyring temporário
                    logger.info(f"⏳ Inicializando GPG com keyring temporário")
                    gpg = gnupg.GPG(gnupghome=gpg_home)
                    gpg.encoding = 'utf-8'
                    logger.info(f"✅ GPG com keyring temporário inicializado com sucesso")

                    # CORREÇÃO: Importa chave PRIVADA do GBD (para descriptografar)
                    gbd_private_result = gpg.import_keys(gbd_private_blob)
                    if not gbd_private_result.fingerprints:
                        raise ValueError(f"❌ Falha ao importar chave privada do GBD: {gbd_private_result.results}")
                    logger.info(f"✅ Chave privada do GBD importada com sucesso: {cfg['source_pvt_key']}")

                    gbd_private_fingerprint = gbd_private_result.fingerprints[0]

                    # CORREÇÃO: Importa chave PÚBLICA da FONTE (para verificar assinatura)
                    fonte_public_result = gpg.import_keys(fonte_public_blob)
                    if not fonte_public_result.fingerprints:
                        raise ValueError(f"❌ Falha ao importar chave pública da fonte: {fonte_public_result.results}")
                    logger.info(f"✅ Chave pública da fonte importada com sucesso: {cfg['gbd_pub_key']}")

                    fonte_public_fingerprint = fonte_public_result.fingerprints[0]

                    # Define confiança para evitar avisos por estar utilizando diretório temporário
                    gpg.trust_keys(gbd_private_fingerprint, 'TRUST_ULTIMATE')
                    gpg.trust_keys(fonte_public_fingerprint, 'TRUST_ULTIMATE')

                    # DIAGNÓSTICO: Lista as chaves importadas para debug
                    logger.info("🔍 Chaves privadas disponíveis:")
                    private_keys = gpg.list_keys(True)  # True = chaves privadas
                    for key in private_keys:
                        logger.info(f"   - ID: {key['keyid']}, Fingerprint: {key['fingerprint']}")
                    
                    logger.info("🔍 Chaves públicas disponíveis:")
                    public_keys = gpg.list_keys(False)  # False = chaves públicas
                    for key in public_keys:
                        logger.info(f"   - ID: {key['keyid']}, Fingerprint: {key['fingerprint']}")

                    logger.info("⏳ Iniciando leitura do arquivo PGP")
                    encrypted_data = pgp_input_path.read_bytes()

                    # tamanho em bytes e MB
                    file_size_bytes = len(encrypted_data)
                    file_size_mb = file_size_bytes / (1024 * 1024)
                    logger.info(f"✅ Arquivo PGP lido com sucesso | Tamanho: {file_size_bytes} bytes ({file_size_mb:.2f} MB)")

                    # CORREÇÃO: Executa descriptografia usando a senha da chave privada do GBD
                    logger.info(f"⏳ Iniciando decriptografia do arquivo PGP (gpg.decrypt)")
                    decrypted_data = gpg.decrypt(
                        encrypted_data,
                        passphrase=gbd_private_key_password  # Senha da chave privada do GBD
                    )

                    # Verifica se a descriptografia foi bem-sucedida
                    if not decrypted_data.ok:
                        error_msg = f"❌ Erro na decriptografia: {decrypted_data.status}"
                        if decrypted_data.stderr:
                            error_msg += f"\nDetalhes: {decrypted_data.stderr}"
                        
                        # DIAGNÓSTICO ADICIONAL: Mostra informações sobre o erro
                        logger.error(f"Status da decriptografia: {decrypted_data.status}")
                        logger.error(f"Stderr: {decrypted_data.stderr}")
                        
                        raise RuntimeError(error_msg)

                    # Verifica o status da assinatura
                    signature_valid = False
                    signature_status = "⚠️ Nenhuma assinatura encontrada"
                    
                    if decrypted_data.signature_id:
                        signature_valid = decrypted_data.valid
                        signature_status = "VÁLIDA" if signature_valid else "INVÁLIDA"
                        
                        if not signature_valid:
                            logger.warning(f"⚠️ Assinatura inválida detectada. Detalhes: {decrypted_data.stderr}")
                    
                    logger.info(f"✅ Arquivo PGP decriptografado com sucesso")

                    # Salva o arquivo XML descriptografado
                    xml_input_path = xml_input_path.with_suffix(".xml")
                    
                    # Garante que o diretório de saída existe
                    xml_input_path.parent.mkdir(parents=True, exist_ok=True)
                    
                    # Escreve o arquivo descriptografado
                    xml_input_path.write_bytes(decrypted_data.data)
                    
                    logger.info(f"Verificação de assinatura: {signature_status}")
                    
                    if signature_valid:
                        logger.info(f"✅ Decriptografia e verificação concluídas: {pgp_input_path.name} → {xml_input_path.name}")
                    else:
                        logger.info(f"✅ Decriptografia OK, ⚠️ mas assinatura inválida ou ausente! XML salvo em: {xml_input_path.name}")
                    
                    return xml_input_path

                finally:
                    # Limpa o diretório temporário do GPG
                    try:
                        shutil.rmtree(gpg_home)

                        logger.info(f">>>> Fim do decrypt_and_verify <<<<")

                    except Exception as cleanup_error:
                        logger.exception(f"⚠️ Falha na limpeza do diretório temporário: {cleanup_error}")
                        raise

            except FileNotFoundError as e:
                logger.exception(f"❌ Arquivo PGP não encontrado: {e}")
                raise
            except ValueError as e:
                logger.exception(f"❌ Erro de configuração: {e}")
                raise
            except RuntimeError as e:
                logger.exception(f"❌ Erro na descriptografia: {e}")
                raise
            except Exception as e:
                logger.exception(f"❌ Erro inesperado durante descriptografia/verificação: {e}")
                raise

        def decrypt_and_verify_debug_keys(self, pgp_filename: str):
            """
            FLUXO: GBD recebe de FONTE
            1) Descriptografa com chave privada do GBD
            2) Verifica assinatura com chave pública da FONTE
            
            O GBD possui apenas:
            - Sua própria chave privada (para descriptografar)
            - A chave pública da fonte (para verificar assinatura)
            """
            try:
                # 1) Descobre o GBD e normaliza o sufixo
                gbd_name = self._get_gbd_name_from_filename(pgp_filename)

                # 2) Pega todas as configs para este prefixo
                configs = self.parent.get_config(self.prefix)

                # 3) Filtra a config cujo gbd_name bate
                cfg = next((cfg for cfg in configs if cfg["gbd_name"] == gbd_name), None)
                if not cfg:
                    raise ValueError(f"Configuração não encontrada para GBD: {gbd_name}")

                # 4) Usa os diretórios configurados
                xml_input_dir = cfg["xml_input_long_dir"]
                pgp_input_dir = cfg["pgp_input_long_dir"]
                
                pgp_input_path = self.parent.build_dated_path(pgp_input_dir, pgp_filename)
                xml_input_path = self.parent.build_dated_path(xml_input_dir, pgp_filename)

                # Valida se o arquivo PGP existe
                if not pgp_input_path.exists():
                    raise FileNotFoundError(f"Arquivo não encontrado: {pgp_input_path}")
                
                print(f"🔍 Processando arquivo: {pgp_filename}")
                print(f"📁 Caminho PGP: {pgp_input_path}")
                print(f"📁 Caminho XML: {xml_input_path}")
                
                # Carrega chaves e senha do key vault
                source_prv_key = dbutils.secrets.get("key-vault-secrets", cfg["source_pvt_key"])
                source_pwd_key = dbutils.secrets.get("key-vault-secrets", cfg["source_pwd_pvt_key"])
                gbd_pub_key = dbutils.secrets.get("key-vault-secrets", cfg["gbd_pub_key"])

                # Valida se as chaves foram carregadas
                if not source_prv_key:
                    raise ValueError(f"Chave privada do GBD não encontrada no key vault: {cfg['source_pvt_key']}")
                if not gbd_pub_key:
                    raise ValueError(f"Chave pública da fonte não encontrada no key vault: {cfg['gbd_pub_key']}")
                if not source_pwd_key:
                    raise ValueError(f"Senha da chave privada não encontrada no key vault: {cfg['source_pwd_key']}")

                print(f"✅ Chaves carregadas do key vault com sucesso")

                # Valida e limpa as chaves
                source_prv_blob = self._validate_and_clean_pgp_key(source_prv_key, "private")
                gbd_pub_blob = self._validate_and_clean_pgp_key(gbd_pub_key, "public")

                print(f"✅ Chaves validadas e limpas")

                # Cria diretório temporário para o GPG home (keyring isolado)
                gpg_home = tempfile.mkdtemp()
                
                try:
                    print(f"🔧 Inicializando GPG em: {gpg_home}")
                    
                    # Inicializa GPG com keyring temporário
                    gpg = gnupg.GPG(gnupghome=gpg_home, verbose=True)  # Ativar verbose para debug
                    gpg.encoding = 'utf-8'

                    # 🔍 NOVO: Debug da versão do GPG
                    try:
                        print(f"📊 Versão do GPG: {gpg.version}")
                    except Exception as e:
                        print(f"⚠️  Não foi possível obter versão do GPG: {e}")

                    # Importa chave privada da Fonte (para descriptografar)
                    print(f"📥 Importando chave privada da Fonte...")
                    source_pub_result = gpg.import_keys(source_prv_blob)
                    if not source_pub_result.fingerprints:
                        print(f"❌ Falha na importação da chave privada da Fonte")
                        print(f"   Resultado: {source_pub_result.results}")
                        print(f"   Count: {source_pub_result.count}")
                        
                        # �� NOVO: Debug detalhado da falha
                        for result in source_pub_result.results:
                            if 'problem' in result:
                                print(f"   Código do problema: {result['problem']}")
                                print(f"   Texto: {result.get('text', 'N/A')}")
                        raise ValueError(f"Falha ao importar chave privada da Fonte: {source_pub_result.results}")
                    
                    source_fingerprint = source_pub_result.fingerprints[0]
                    print(f"✅ Chave privada da Fonte importada: {source_fingerprint}")

                    # Importa chave pública do GBD (para verificar assinatura)
                    print(f"📥 Importando chave pública do GBD...")
                    gbd_pub_result = gpg.import_keys(gbd_pub_blob)
                    if not gbd_pub_result.fingerprints:
                        print(f"❌ Falha na importação da chave pública do GBD")
                        print(f"   Resultado: {gbd_pub_result.results}")
                        print(f"   Count: {gbd_pub_result.count}")
                        
                        # �� NOVO: Debug detalhado da falha
                        for result in gbd_pub_result.results:
                            if 'problem' in result:
                                print(f"   Código do problema: {result['problem']}")
                                print(f"   Texto: {result.get('text', 'N/A')}")
                                
                                # �� NOVO: Mapeia códigos de problema
                                problem_descriptions = {
                                    '0': 'Other failure',
                                    '1': 'No valid key found',
                                    '2': 'Invalid key format',
                                    '3': 'Key already exists',
                                    '4': 'Key not found',
                                    '5': 'Invalid signature',
                                    '6': 'Invalid passphrase',
                                    '7': 'No secret key',
                                    '8': 'No public key',
                                    '9': 'Key expired',
                                    '10': 'Key revoked',
                                    '11': 'Key not trusted',
                                    '12': 'Key not valid',
                                    '13': 'Key not found in keyring',
                                    '14': 'Key not available',
                                    '15': 'Key not suitable',
                                    '16': 'Key not enabled',
                                    '17': 'Key not available for signing',
                                    '18': 'Key not available for encryption',
                                    '19': 'Key not available for authentication',
                                    '20': 'Key not available for certification'
                                }
                                
                                if result['problem'] in problem_descriptions:
                                    print(f"   Descrição: {problem_descriptions[result['problem']]}")
                        
                        raise ValueError(f"Falha ao importar chave pública do GBD: {gbd_pub_result.results}")
                    
                    gbd_fingerprint = gbd_pub_result.fingerprints[0]
                    print(f"✅ Chave pública do GBD importada: {gbd_fingerprint}")

                    # 🔑 NOVO: Mostra fingerprints para debug
                    print(f"\n🔑 FINGERPRINTS DAS CHAVES:")
                    print(f"   Chave privada da Fonte: {source_fingerprint}")
                    print(f"   Chave pública do GBD:   {gbd_fingerprint}")

                    # 🔍 NOVO: Lista todas as chaves importadas para debug
                    print(f"\n📋 CHAVES IMPORTADAS NO KEYRING:")
                    try:
                        keys = gpg.list_keys()
                        for key in keys:
                            print(f"   - {key['fingerprint']} ({key['uids'][0] if key['uids'] else 'N/A'})")
                    except Exception as e:
                        print(f"⚠️  Não foi possível listar chaves: {e}")

                    # Define confiança para evitar avisos por estar utilizando diretorio temporario
                    gpg.trust_keys(gbd_fingerprint, 'TRUST_ULTIMATE')
                    gpg.trust_keys(source_fingerprint, 'TRUST_ULTIMATE')
                    print(f"✅ Confiança definida para as chaves")

                    # Lê o arquivo PGP como bytes
                    print(f"📖 Lendo arquivo PGP...")
                    encrypted_data = pgp_input_path.read_bytes()
                    print(f"✅ Arquivo PGP lido: {len(encrypted_data)} bytes")

                    # Executa descriptografia e verificação de assinatura
                    print(f"\n🔓 INICIANDO DESCRIPTOGRAFIA...")
                    decrypted_data = gpg.decrypt(
                        encrypted_data,
                        passphrase=source_pwd_key  # Senha da chave privada da Fonte
                    )

                    # Verifica se a descriptografia foi bem-sucedida
                    if not decrypted_data.ok:
                        error_msg = f"Erro na descriptografia: {decrypted_data.status}"
                        if decrypted_data.stderr:
                            error_msg += f"\nDetalhes: {decrypted_data.stderr}"
                        raise RuntimeError(error_msg)

                    print(f"✅ Descriptografia concluída com sucesso!")

                    # 🔍 NOVO: Informações detalhadas da assinatura
                    print(f"\n🔍 VERIFICANDO ASSINATURA...")
                    
                    signature_valid = False  # Inicializa a variável
                    
                    if decrypted_data.signature_id:
                        signature_valid = decrypted_data.valid
                        signature_status = "VÁLIDA" if signature_valid else "INVÁLIDA"
                        
                        print(f"🔍 Detalhes da assinatura:")
                        print(f"   ID da assinatura: {decrypted_data.signature_id}")
                        print(f"   Fingerprint da chave que assinou: {decrypted_data.signature_id}")
                        print(f"   Status: {signature_status}")
                        
                        if not signature_valid:
                            print(f"❌ Assinatura inválida detectada.")
                            print(f"   Detalhes: {decrypted_data.stderr}")
                            print(f"   Possível causa: Chave pública incorreta ou chave privada diferente")
                    else:
                        signature_status = "Nenhuma assinatura encontrada"
                        print(f"⚠️  Nenhuma assinatura encontrada no arquivo!")
                        print(f"   Possível causa: Arquivo não foi assinado ou chave pública incorreta")

                    # Salva o arquivo XML descriptografado
                    xml_input_path = xml_input_path.with_suffix(".xml")
                    
                    # Garante que o diretório de saída existe
                    xml_input_path.parent.mkdir(parents=True, exist_ok=True)
                    
                    # Escreve o arquivo descriptografado
                    xml_input_path.write_bytes(decrypted_data.data)
                    
                    print(f"\n📝 RESULTADO FINAL:")
                    print(f"   Verificação de assinatura: {signature_status}")
                    
                    if signature_valid:
                        print(f"   ✅ Descriptografia e verificação concluídas: {pgp_input_path.name} → {xml_input_path.name}")
                    else:
                        print(f"   ⚠️  Descriptografia OK, mas assinatura inválida ou ausente!")
                        print(f"   �� XML salvo em: {xml_input_path.name}")
                    
                    return xml_input_path

                finally:
                    # Limpa o diretório temporário do GPG
                    try:
                        shutil.rmtree(gpg_home)
                        print(f"🧹 Diretório temporário GPG limpo: {gpg_home}")
                    except Exception as cleanup_error:
                        print(f"⚠️  Aviso: Falha na limpeza do diretório temporário: {cleanup_error}")

            except FileNotFoundError as e:
                print(f"❌ Arquivo XML não encontrado: {e}")
                raise
            except ValueError as e:
                print(f"❌ Erro de configuração: {e}")
                raise
            except RuntimeError as e:
                print(f"❌ Erro na descriptografia: {e}")
                raise
            except Exception as e:
                print(f"❌ Erro inesperado durante descriptografia/verificação: {e}")
                raise

            """
            Limpa chave GPG antiga para compatibilidade com versões mais recentes
            """
            print("�� Limpando chave GPG para compatibilidade...")
            
            # Remove linha Version problemática que pode causar conflitos
            lines = key_content.split('\n')
            cleaned_lines = []
            
            for line in lines:
                # Remove linha Version que pode causar problemas de compatibilidade
                if not line.startswith("Version:"):
                    cleaned_lines.append(line)
                else:
                    print(f"   ⚠️  Linha Version removida para compatibilidade: {line[:50]}...")
            
            # Reconstrói sem a linha Version
            cleaned = '\n'.join(cleaned_lines)
            
            # Adiciona header limpo se necessário
            if "-----BEGIN PGP PUBLIC KEY BLOCK-----" in cleaned:
                cleaned = "-----BEGIN PGP PUBLIC KEY BLOCK-----\n\n" + cleaned.replace("-----BEGIN PGP PUBLIC KEY BLOCK-----", "")
            
                print(f"   ✅ Chave limpa para compatibilidade")
            return cleaned


            """
            FLUXO: Fonte → GBD
            1) Assina com chave privada da FONTE
            2) Criptografa com chave pública do GBD
            
            A FONTE possui apenas:
            - Sua própria chave privada (para assinar)
            - A chave pública do GBD (para criptografar)
            """                      
            try:
                # 1) Descobre o GBD e normaliza o sufixo
                gbd_name = self._get_gbd_name_from_filename(xml_filename)

                # 2) Pega todas as configs para este prefixo
                configs = self.parent.get_config(self.prefix)

                config_path = "/Volumes/nie_dev/shared/vl_cadastro_positivo/pyxmlgenerator/config/get_config.json"
                with open(config_path, 'w') as config_file:
                    json.dump(configs, config_file)

                # 3) Filtra a config cujo gbd_name bate
                cfg = next((cfg for cfg in configs if cfg["gbd_name"] == gbd_name), None)
                if not cfg:
                    raise ValueError(f"Configuração não encontrada para GBD: {gbd_name}")

                # 4) Usa os diretórios PGP configurados
                xml_output_dir = cfg["xml_output_long_dir"]
                pgp_output_dir = cfg["pgp_output_long_dir"]
                pgp_output_dir_adf = cfg["pgp_output_long_dir_adf"]
                
                xml_output_path = self.parent.build_dated_path(xml_output_dir, xml_filename)
                pgp_output_path = self.parent.build_dated_path(pgp_output_dir, xml_filename)
                pgp_output_path_adf = self.parent.build_dated_path(pgp_output_dir_adf, xml_filename)

                # Valida se o arquivo XML existe
                if not xml_output_path.exists():
                    raise FileNotFoundError(f"Arquivo não encontrado: {xml_output_path}")
                
                print(f"�� DEBUG: Processando arquivo para criptografia: {xml_filename}")
                print(f"📁 Caminho XML: {xml_output_path}")
                print(f"📁 Caminho PGP: {pgp_output_path}")
                
                # Carrega chaves e senha do key vault
                fonte_prv_key = dbutils.secrets.get("key-vault-secrets", cfg["source_pvt_key"])
                fonte_pwd_key = dbutils.secrets.get("key-vault-secrets", cfg["source_pwd_pvt_key"])
                gbd_pub_key = dbutils.secrets.get("key-vault-secrets", cfg["gbd_pub_key"])

                # Valida se as chaves foram carregadas
                if not fonte_prv_key:
                    raise ValueError(f"Chave privada da fonte não encontrada no key vault: {cfg['source_pvt_key']}")
                if not gbd_pub_key:
                    raise ValueError(f"Chave pública do GBD não encontrada no key vault: {cfg['gbd_pub_key']}")
                if not fonte_pwd_key:
                    raise ValueError(f"Senha da chave privada não encontrada no key vault: {cfg['source_pwd_pvt_key']}")
                
                print(f"✅ Chaves carregadas do key vault com sucesso")
                
                # Valida e limpa as chaves
                fonte_prv_blob = self._validate_and_clean_pgp_key(fonte_prv_key, "private")
                gbd_pub_blob = self._validate_and_clean_pgp_key(gbd_pub_key, "public")

                # 🔧 NOVO: Limpa chave do GBD para compatibilidade
                gbd_pub_blob = self.clean_old_gpg_key(gbd_pub_blob)

                print(f"✅ Chaves validadas, limpas e preparadas para compatibilidade")

                # Cria diretório temporário para o GPG home (keyring isolado)
                gpg_home = tempfile.mkdtemp()
                
                try:
                    print(f"🔧 Inicializando GPG em: {gpg_home}")
                    
                    # 🔧 NOVO: Inicializa GPG com opções de compatibilidade CORRIGIDAS
                    gpg = gnupg.GPG(gnupghome=gpg_home, verbose=True)
                    gpg.encoding = 'utf-8'
                    
                    # 🔧 CORRIGIDO: Opções de compatibilidade válidas para GnuPG 2.4.4
                    gpg.options = [
                        '--no-tty',
                        '--batch',
                        '--allow-old-cipher-algos',      # Permite algoritmos de criptografia antigos
                        '--allow-weak-key-signatures',   # Aceita assinaturas de chaves antigas
                        '--ignore-time-conflict'         # Ignora problemas de timestamp
                    ]
                    
                    print(f"✅ Opções de compatibilidade configuradas para chaves antigas")

                    # 🔍 DEBUG: Versão do GPG
                    try:
                        print(f"📊 Versão do GPG: {gpg.version}")
                    except Exception as e:
                        print(f"⚠️  Não foi possível obter versão do GPG: {e}")

                    # Importa chave privada da FONTE
                    print(f"📥 DEBUG: Importando chave privada da FONTE...")
                    print(f"   Tamanho da chave: {len(fonte_prv_blob)} caracteres")
                    print(f"   Primeiros 100 chars: {fonte_prv_blob[:100]}...")
                    
                    fonte_prv_result = gpg.import_keys(fonte_prv_blob)
                    
                    print(f"�� RESULTADO DA IMPORTAÇÃO DA CHAVE PRIVADA DA FONTE:")
                    print(f"   Fingerprints: {fonte_prv_result.fingerprints}")
                    print(f"   Results: {fonte_prv_result.results}")
                    print(f"   Count: {fonte_prv_result.count}")
                    
                    if not fonte_prv_result.fingerprints:
                        print(f"❌ FALHA na importação da chave privada da FONTE!")
                        print(f"   Analisando detalhes da falha...")
                        
                        # Debug detalhado da falha
                        for result in fonte_prv_result.results:
                            if 'problem' in result:
                                problem_code = result['problem']
                                print(f"   �� Código do problema: {problem_code}")
                                print(f"   �� Texto: {result.get('text', 'N/A')}")
                        
                        raise ValueError(f"❌ Falha ao importar chave privada da fonte: {fonte_prv_result.results}")
                    
                    fonte_fingerprint = fonte_prv_result.fingerprints[0]
                    print(f"✅ Chave privada da FONTE importada: {fonte_fingerprint}")

                    # Importa chave pública do GBD (agora com compatibilidade)
                    print(f"📥 DEBUG: Importando chave pública do GBD (com compatibilidade)...")
                    print(f"   Tamanho da chave: {len(gbd_pub_blob)} caracteres")
                    print(f"   Chave completa: {gbd_pub_blob} ")
                    
                    gbd_pub_result = gpg.import_keys(gbd_pub_blob)
                    
                    print(f"�� RESULTADO DA IMPORTAÇÃO DA CHAVE PÚBLICA DO GBD:")
                    print(f"   Fingerprints: {gbd_pub_result.fingerprints}")
                    print(f"   Results: {gbd_pub_result.results}")
                    print(f"   Count: {gbd_pub_result.count}")
                    
                    if not gbd_pub_result.fingerprints:
                        print(f"❌ FALHA na importação da chave pública do GBD!")
                        print(f"   Analisando detalhes da falha...")
                        
                        # Debug detalhado da falha
                        for result in gbd_pub_result.results:
                            if 'problem' in result:
                                problem_code = result['problem']
                                print(f"   �� Código do problema: {problem_code}")
                                print(f"   �� Texto: {result.get('text', 'N/A')}")
                        
                        # 🔧 NOVO: Sugestões específicas para compatibilidade
                        print(f"\n�� SUGESTÕES DE CORREÇÃO PARA COMPATIBILIDADE:")
                        print(f"   1. A chave foi criada com GnuPG 2.0.22 (muito antiga)")
                        print(f"   2. Opções de compatibilidade já foram aplicadas")
                        print(f"   3. Chave foi limpa para remover conflitos de formato")
                        print(f"   4. Se ainda falhar, re-exporte a chave do sistema original")
                        
                        raise ValueError(f"❌ Falha ao importar chave pública do GBD: {gbd_pub_result.results}")
                    
                    gbd_fingerprint = gbd_pub_result.fingerprints[0]
                    print(f"✅ Chave pública do GBD importada: {gbd_fingerprint}")

                    # 🔑 DEBUG: Mostra fingerprints para debug
                    print(f"\n🔑 FINGERPRINTS DAS CHAVES:")
                    print(f"   Chave privada da FONTE: {fonte_fingerprint}")
                    print(f"   Chave pública do GBD:   {gbd_fingerprint}")
                    print(f"\n📋 COMPARAÇÃO COM FINGERPRINTS ESPERADOS:")
                    print(f"   Fonte esperado: 7CAD43EFDC656E8C852BA696433E598C879B7498")
                    print(f"   GBD esperado:   A397A770C9B6755AE0D2D570A8949878A1E99C0C")

                    # ⚠️ DEBUG: Verifica compatibilidade
                    expected_fonte_fingerprint = "7CAD43EFDC656E8C852BA696433E598C879B7498"
                    expected_gbd_fingerprint = "A397A770C9B6755AE0D2D570A8949878A1E99C0C"

                    fingerprints_match = True
                    
                    if fonte_fingerprint != expected_fonte_fingerprint:
                        print(f"\n⚠️  ATENÇÃO: Fingerprint da chave privada da FONTE não confere!")
                        print(f"   Esperado: {expected_fonte_fingerprint}")
                        print(f"   Encontrado: {fonte_fingerprint}")
                        fingerprints_match = False

                    if gbd_fingerprint != expected_gbd_fingerprint:
                        print(f"\n⚠️  ATENÇÃO: Fingerprint da chave pública do GBD não confere!")
                        print(f"   Esperado: {expected_gbd_fingerprint}")
                        print(f"   Encontrado: {gbd_fingerprint}")
                        fingerprints_match = False

                    if fingerprints_match:
                        print(f"\n✅ Todos os fingerprints conferem!")

                    # DEBUG: Lista todas as chaves importadas para debug
                    print(f"\n📋 CHAVES IMPORTADAS NO KEYRING:")
                    try:
                        keys = gpg.list_keys()
                        for key in keys:
                            print(f"   - {key['fingerprint']} ({key['uids'][0] if key['uids'] else 'N/A'})")
                    except Exception as e:
                        print(f"⚠️  Não foi possível listar chaves: {e}")

                    # Define confiança para evitar avisos por estar utilizando diretorio temporario
                    gpg.trust_keys(fonte_fingerprint, 'TRUST_ULTIMATE')
                    gpg.trust_keys(gbd_fingerprint, 'TRUST_ULTIMATE')
                    print(f"✅ Confiança definida para as chaves")

                    # Lê o arquivo XML como bytes
                    print(f"📖 Lendo arquivo XML...")
                    input_data = xml_output_path.read_bytes()
                    print(f"✅ Arquivo XML lido: {len(input_data)} bytes")

                    # Executa criptografia e assinatura
                    print(f"\n🔐 INICIANDO CRIPTOGRAFIA E ASSINATURA...")
                    print(f"   Assinando com chave privada da FONTE: {fonte_fingerprint}")
                    print(f"   Criptografando com chave pública do GBD: {gbd_fingerprint}")
                    
                    encrypted_data = gpg.encrypt(
                        input_data,
                        recipients=[gbd_fingerprint],    # Criptografa PARA o GBD
                        sign=fonte_fingerprint,          # Assina COM a chave da FONTE
                        passphrase=fonte_pwd_key,        # Senha da chave privada da FONTE
                        armor=False  # Saída em formato binário (.pgp)
                    )

                    # Verifica se a criptografia foi bem-sucedida
                    if not encrypted_data.ok:
                        error_msg = f"❌ Erro na criptografia/assinatura: {encrypted_data.status}"
                        if encrypted_data.stderr:
                            error_msg += f"\nDetalhes: {encrypted_data.stderr}"
                        raise RuntimeError(error_msg)

                    print(f"✅ Criptografia e assinatura concluídas com sucesso!")

                    # �� DEBUG: Informações detalhadas da assinatura
                    print(f"\n🔍 VERIFICANDO ASSINATURA INCLUÍDA...")
                    
                    if encrypted_data.signature_id:
                        print(f"✅ Assinatura incluída no arquivo criptografado!")
                        print(f"   ID da assinatura: {encrypted_data.signature_id}")
                        print(f"   Fingerprint da chave que assinou: {encrypted_data.signature_id}")
                    else:
                        print(f"⚠️  Nenhuma assinatura foi incluída!")
                        print(f"   Possível causa: Problema com a chave privada da FONTE")

                    # Salva o arquivo .pgp
                    # Remove a extensão e adiciona .pgp
                    pgp_output_path = pgp_output_path.with_suffix("")
                    
                    # Garante que o diretório de saída existe
                    pgp_output_path.parent.mkdir(parents=True, exist_ok=True)
                    
                    # Escreve o arquivo criptografado
                    pgp_output_path.write_bytes(encrypted_data.data)

                    # Escreve o arquivo criptografado no diretório do ADF
                    pgp_output_path_adf = pgp_output_path_adf.with_suffix("")
                    pgp_output_path_adf.parent.mkdir(parents=True, exist_ok=True)
                    pgp_output_path_adf.write_bytes(encrypted_data.data)
                    
                    print(f"\n📝 RESULTADO FINAL:")
                    print(f"   Arquivo XML criptografado e assinado com sucesso!")
                    print(f"   �� PGP salvo em: {pgp_output_path.name}")
                    print(f"   �� Tamanho do arquivo PGP: {len(encrypted_data.data)} bytes")
                    
                    return pgp_output_path 

                finally:
                    # Limpa o diretório temporário do GPG
                    try:
                        shutil.rmtree(gpg_home)
                        print(f"🧹 Diretório temporário GPG limpo: {gpg_home}")
                    except Exception as cleanup_error:
                        print(f"⚠️  Aviso: Falha na limpeza do diretório temporário: {cleanup_error}")

            except FileNotFoundError as e:
                print(f"❌ Arquivo não encontrado: {e}")
                raise
            except ValueError as e:
                print(f"❌ Erro de configuração: {e}")
                raise
            except RuntimeError as e:
                print(f"❌ Erro na criptografia: {e}")
                raise
            except Exception as e:
                print(f"❌ Erro inesperado durante criptografia/assinatura: {e}")
                raise
        
        def encrypt_and_sign_debug_local_key(self, xml_filename: str):
            """
            FLUXO: Fonte → GBD
            1) Assina com chave privada da FONTE
            2) Criptografa com chave pública do GBD
            
            A FONTE possui apenas:
            - Sua própria chave privada (para assinar)
            - A chave pública do GBD (para criptografar)
            """                      
            try:
                # 1) Descobre o GBD e normaliza o sufixo
                gbd_name = self._get_gbd_name_from_filename(xml_filename)

                # 2) Pega todas as configs para este prefixo
                configs = self.parent.get_config(self.prefix)

                config_path = "/Volumes/nie_dev/shared/vl_cadastro_positivo/pyxmlgenerator/config/get_config.json"
                with open(config_path, 'w') as config_file:
                    json.dump(configs, config_file)

                # 3) Filtra a config cujo gbd_name bate
                cfg = next((cfg for cfg in configs if cfg["gbd_name"] == gbd_name), None)
                if not cfg:
                    raise ValueError(f"Configuração não encontrada para GBD: {gbd_name}")

                # 4) Usa os diretórios PGP configurados
                xml_output_dir = cfg["xml_output_long_dir"]
                pgp_output_dir = cfg["pgp_output_long_dir"]
                pgp_output_dir_adf = cfg["pgp_output_long_dir_adf"]
                
                xml_output_path = self.parent.build_dated_path(xml_output_dir, xml_filename)
                pgp_output_path = self.parent.build_dated_path(pgp_output_dir, xml_filename)
                pgp_output_path_adf = self.parent.build_dated_path(pgp_output_dir_adf, xml_filename)

                # Valida se o arquivo XML existe
                if not xml_output_path.exists():
                    raise FileNotFoundError(f"Arquivo não encontrado: {xml_output_path}")
                
                print(f" DEBUG: Processando arquivo para criptografia: {xml_filename}")
                print(f"📁 Caminho XML: {xml_output_path}")
                print(f"📁 Caminho PGP: {pgp_output_path}")
                
                # Carrega chave do GBD diretamente do arquivo
                gbd_pub_key_path = "/Volumes/nie_dev/shared/vl_cadastro_positivo/pyxmlgenerator/config/keys/update_MFT_2027.asc"
                
                # Verifica se o arquivo da chave existe
                if not Path(gbd_pub_key_path).exists():
                    raise FileNotFoundError(f"Arquivo da chave GBD não encontrado: {gbd_pub_key_path}")
                
                # Lê a chave diretamente do arquivo
                try:
                    with open(gbd_pub_key_path, 'r', encoding='utf-8') as f:
                        gbd_pub_key = f.read()
                    print(f"✅ Chave do GBD lida diretamente do arquivo: {gbd_pub_key_path}")
                except Exception as e:
                    raise ValueError(f"Erro ao ler arquivo da chave GBD: {e}")
                
                # Carrega chaves e senha do key vault (mantém as outras chaves)
                fonte_prv_key = dbutils.secrets.get("key-vault-secrets", cfg["source_pvt_key"])
                fonte_pwd_key = dbutils.secrets.get("key-vault-secrets", cfg["source_pwd_pvt_key"])

                # Valida se as chaves foram carregadas
                if not fonte_prv_key:
                    raise ValueError(f"Chave privada da fonte não encontrada no key vault: {cfg['source_pvt_key']}")
                if not gbd_pub_key:
                    raise ValueError(f"Chave pública do GBD não foi lida do arquivo: {gbd_pub_key_path}")
                if not fonte_pwd_key:
                    raise ValueError(f"Senha da chave privada não encontrada no key vault: {cfg['source_pwd_pvt_key']}")
                
                print(f"✅ Chaves carregadas com sucesso (Fonte via secret, GBD via arquivo)")
                
                # 🔍 DEBUG: Mostra informações da chave do GBD
                print(f" DEBUG: Chave do GBD carregada:")
                print(f"   Arquivo: {gbd_pub_key_path}")
                print(f"   Tamanho: {len(gbd_pub_key)} caracteres")
                print(f"   Primeiros 100 chars: {gbd_pub_key[:100]}...")
                
                # Valida e limpa as chaves
                fonte_prv_blob = self._validate_and_clean_pgp_key(fonte_prv_key, "private")
                gbd_pub_blob = self._validate_and_clean_pgp_key(gbd_pub_key, "public")

                # 🔧 NOVO: Limpa chave do GBD para compatibilidade
                gbd_pub_blob = self.clean_old_gpg_key(gbd_pub_blob)

                print(f"✅ Chaves validadas, limpas e preparadas para compatibilidade")

                # Cria diretório temporário para o GPG home (keyring isolado)
                gpg_home = tempfile.mkdtemp()
                
                try:
                    print(f"🔧 Inicializando GPG em: {gpg_home}")
                    
                    # 🔧 NOVO: Inicializa GPG com opções de compatibilidade CORRIGIDAS
                    gpg = gnupg.GPG(gnupghome=gpg_home, verbose=True)
                    gpg.encoding = 'utf-8'
                    
                    # 🔧 CORRIGIDO: Opções de compatibilidade válidas para GnuPG 2.4.4
                    gpg.options = [
                        '--no-tty',
                        '--batch',
                        '--allow-old-cipher-algos',      # Permite algoritmos de criptografia antigos
                        '--allow-weak-key-signatures',   # Aceita assinaturas de chaves antigas
                        '--ignore-time-conflict'         # Ignora problemas de timestamp
                    ]
                    
                    print(f"✅ Opções de compatibilidade configuradas para chaves antigas")

                    # 🔍 DEBUG: Versão do GPG
                    try:
                        print(f"📊 Versão do GPG: {gpg.version}")
                    except Exception as e:
                        print(f"⚠️  Não foi possível obter versão do GPG: {e}")

                    # Importa chave privada da FONTE
                    print(f"📥 DEBUG: Importando chave privada da FONTE...")
                    print(f"   Tamanho da chave: {len(fonte_prv_blob)} caracteres")
                    print(f"   Primeiros 100 chars: {fonte_prv_blob[:100]}...")
                    
                    fonte_prv_result = gpg.import_keys(fonte_prv_blob)
                    
                    print(f" RESULTADO DA IMPORTAÇÃO DA CHAVE PRIVADA DA FONTE:")
                    print(f"   Fingerprints: {fonte_prv_result.fingerprints}")
                    print(f"   Results: {fonte_prv_result.results}")
                    print(f"   Count: {fonte_prv_result.count}")
                    
                    if not fonte_prv_result.fingerprints:
                        print(f"❌ FALHA na importação da chave privada da FONTE!")
                        print(f"   Analisando detalhes da falha...")
                        
                        # Debug detalhado da falha
                        for result in fonte_prv_result.results:
                            if 'problem' in result:
                                problem_code = result['problem']
                                print(f"   Código do problema: {problem_code}")
                                print(f"   Texto: {result.get('text', 'N/A')}")
                        
                        raise ValueError(f"❌ Falha ao importar chave privada da fonte: {fonte_prv_result.results}")
                    
                    fonte_fingerprint = fonte_prv_result.fingerprints[0]
                    print(f"✅ Chave privada da FONTE importada: {fonte_fingerprint}")

                    # Importa chave pública do GBD (agora com compatibilidade)
                    print(f"📥 DEBUG: Importando chave pública do GBD (com compatibilidade)...")
                    print(f"   Tamanho da chave: {len(gbd_pub_blob)} caracteres")
                    print(f"   Primeiros 100 chars: {gbd_pub_blob[:100]}...")
                    
                    gbd_pub_result = gpg.import_keys(gbd_pub_blob)
                    
                    print(f" RESULTADO DA IMPORTAÇÃO DA CHAVE PÚBLICA DO GBD:")
                    print(f"   Fingerprints: {gbd_pub_result.fingerprints}")
                    print(f"   Results: {gbd_pub_result.results}")
                    print(f"   Count: {gbd_pub_result.count}")
                    
                    if not gbd_pub_result.fingerprints:
                        print(f"❌ FALHA na importação da chave pública do GBD!")
                        print(f"   Analisando detalhes da falha...")
                        
                        # Debug detalhado da falha
                        for result in gbd_pub_result.results:
                            if 'problem' in result:
                                problem_code = result['problem']
                                print(f"   Código do problema: {problem_code}")
                                print(f"   Texto: {result.get('text', 'N/A')}")
                        
                        # 🔧 NOVO: Sugestões específicas para compatibilidade
                        print(f"\n SUGESTÕES DE CORREÇÃO PARA COMPATIBILIDADE:")
                        print(f"   1. A chave foi criada com GnuPG 2.0.22 (muito antiga)")
                        print(f"   2. Opções de compatibilidade já foram aplicadas")
                        print(f"   3. Chave foi limpa para remover conflitos de formato")
                        print(f"   4. Se ainda falhar, re-exporte a chave do sistema original")
                        
                        raise ValueError(f"❌ Falha ao importar chave pública do GBD: {gbd_pub_result.results}")
                    
                    gbd_fingerprint = gbd_pub_result.fingerprints[0]
                    print(f"✅ Chave pública do GBD importada: {gbd_fingerprint}")

                    # 🔑 DEBUG: Mostra fingerprints para debug
                    print(f"\n🔑 FINGERPRINTS DAS CHAVES:")
                    print(f"   Chave privada da FONTE: {fonte_fingerprint}")
                    print(f"   Chave pública do GBD:   {gbd_fingerprint}")
                    print(f"\n📋 COMPARAÇÃO COM FINGERPRINTS ESPERADOS:")
                    print(f"   Fonte esperado: 7CAD43EFDC656E8C852BA696433E598C879B7498")
                    print(f"   GBD esperado:   A397A770C9B6755AE0D2D570A8949878A1E99C0C")

                    # ⚠️ DEBUG: Verifica compatibilidade
                    expected_fonte_fingerprint = "7CAD43EFDC656E8C852BA696433E598C879B7498"
                    expected_gbd_fingerprint = "A397A770C9B6755AE0D2D570A8949878A1E99C0C"

                    fingerprints_match = True
                    
                    if fonte_fingerprint != expected_fonte_fingerprint:
                        print(f"\n⚠️  ATENÇÃO: Fingerprint da chave privada da FONTE não confere!")
                        print(f"   Esperado: {expected_fonte_fingerprint}")
                        print(f"   Encontrado: {fonte_fingerprint}")
                        fingerprints_match = False

                    if gbd_fingerprint != expected_gbd_fingerprint:
                        print(f"\n⚠️  ATENÇÃO: Fingerprint da chave pública do GBD não confere!")
                        print(f"   Esperado: {expected_gbd_fingerprint}")
                        print(f"   Encontrado: {gbd_fingerprint}")
                        fingerprints_match = False

                    if fingerprints_match:
                        print(f"\n✅ Todos os fingerprints conferem!")

                    # DEBUG: Lista todas as chaves importadas para debug
                    print(f"\n📋 CHAVES IMPORTADAS NO KEYRING:")
                    try:
                        keys = gpg.list_keys()
                        for key in keys:
                            print(f"   - {key['fingerprint']} ({key['uids'][0] if key['uids'] else 'N/A'})")
                    except Exception as e:
                        print(f"⚠️  Não foi possível listar chaves: {e}")

                    # Define confiança para evitar avisos por estar utilizando diretorio temporario
                    gpg.trust_keys(fonte_fingerprint, 'TRUST_ULTIMATE')
                    gpg.trust_keys(gbd_fingerprint, 'TRUST_ULTIMATE')
                    print(f"✅ Confiança definida para as chaves")

                    # Lê o arquivo XML como bytes
                    print(f"📖 Lendo arquivo XML...")
                    input_data = xml_output_path.read_bytes()
                    print(f"✅ Arquivo XML lido: {len(input_data)} bytes")

                    # Executa criptografia e assinatura
                    print(f"\n🔐 INICIANDO CRIPTOGRAFIA E ASSINATURA...")
                    print(f"   Assinando com chave privada da FONTE: {fonte_fingerprint}")
                    print(f"   Criptografando com chave pública do GBD: {gbd_fingerprint}")
                    
                    encrypted_data = gpg.encrypt(
                        input_data,
                        recipients=[gbd_fingerprint],    # Criptografa PARA o GBD
                        sign=fonte_fingerprint,          # Assina COM a chave da FONTE
                        passphrase=fonte_pwd_key,        # Senha da chave privada da FONTE
                        armor=False  # Saída em formato binário (.pgp)
                    )

                    # Verifica se a criptografia foi bem-sucedida
                    if not encrypted_data.ok:
                        error_msg = f"❌ Erro na criptografia/assinatura: {encrypted_data.status}"
                        if encrypted_data.stderr:
                            error_msg += f"\nDetalhes: {encrypted_data.stderr}"
                        raise RuntimeError(error_msg)

                    print(f"✅ Criptografia e assinatura concluídas com sucesso!")

                    # DEBUG: Informações detalhadas da assinatura
                    print(f"\n🔍 VERIFICANDO ASSINATURA INCLUÍDA...")
                    
                    if encrypted_data.signature_id:
                        print(f"✅ Assinatura incluída no arquivo criptografado!")
                        print(f"   ID da assinatura: {encrypted_data.signature_id}")
                        print(f"   Fingerprint da chave que assinou: {encrypted_data.signature_id}")
                    else:
                        print(f"⚠️  Nenhuma assinatura foi incluída!")
                        print(f"   Possível causa: Problema com a chave privada da FONTE")

                    # Salva o arquivo .pgp
                    # Remove a extensão e adiciona .pgp
                    pgp_output_path = pgp_output_path.with_suffix("")
                    
                    # Garante que o diretório de saída existe
                    pgp_output_path.parent.mkdir(parents=True, exist_ok=True)
                    
                    # Escreve o arquivo criptografado
                    pgp_output_path.write_bytes(encrypted_data.data)

                    # Escreve o arquivo criptografado no diretório do ADF
                    pgp_output_path_adf = pgp_output_path_adf.with_suffix("")
                    pgp_output_path_adf.parent.mkdir(parents=True, exist_ok=True)
                    pgp_output_path_adf.write_bytes(encrypted_data.data)
                    
                    print(f"\n📝 RESULTADO FINAL:")
                    print(f"   Arquivo XML criptografado e assinado com sucesso!")
                    print(f"   PGP salvo em: {pgp_output_path.name}")
                    print(f"   Tamanho do arquivo PGP: {len(encrypted_data.data)} bytes")
                    
                    return pgp_output_path 

                finally:
                    # Limpa o diretório temporário do GPG
                    try:
                        shutil.rmtree(gpg_home)
                        print(f"🧹 Diretório temporário GPG limpo: {gpg_home}")
                    except Exception as cleanup_error:
                        print(f"⚠️  Aviso: Falha na limpeza do diretório temporário: {cleanup_error}")

            except FileNotFoundError as e:
                print(f"❌ Arquivo não encontrado: {e}")
                raise
            except ValueError as e:
                print(f"❌ Erro de configuração: {e}")
                raise
            except RuntimeError as e:
                print(f"❌ Erro na criptografia: {e}")
                raise
            except Exception as e:
                print(f"❌ Erro inesperado durante criptografia/assinatura: {e}")
                raise

        
            """
            Importa SOMENTE a chave pública do GBD (via Key Vault ou arquivo local) e imprime:
              1) key_blob após _validate_and_clean_pgp_key
              2) key_blob após reparo estrito do ASCII armor (robusto p/ Version:/Comment: inline e checksum '=XXXX' inline)
              3) resumo da importação (OK/erro, fingerprint, fonte, versão do GPG)
            Não retorna nada.
            """
            # ---- helpers locais ----
            import os, re, tempfile, shutil
            from pathlib import Path
            import gnupg

            def _norm(s: str) -> str:
                return re.sub(r'[\s/_-]+', '', (s or '')).casefold()

            def _fmt_fp(fp: Optional[str]) -> str:
                if not fp:
                    return "—"
                fp = fp.replace(" ", "").upper()
                return " ".join(fp[i:i+4] for i in range(0, len(fp), 4))

            def _short_ref(ref: Optional[str]) -> str:
                if not ref:
                    return "—"
                return f".../{os.path.basename(ref)}" if ("/" in ref or "\\" in ref) else ref

            def _repair_armored_public_key(key_text: str) -> str:
                """
                Repara ASCII armor de PGP PUBLIC KEY:
                - remove 'Version:' e 'Comment:' (mas PRESERVA payload se vier na mesma linha)
                - extrai checksum '=XXXX' mesmo se vier colado ao final da linha do payload
                - remove whitespaces internos do payload e rewrap em 64 colunas
                """
                header = "-----BEGIN PGP PUBLIC KEY BLOCK-----"
                footer = "-----END PGP PUBLIC KEY BLOCK-----"

                s = (key_text or "").strip().replace("\r\n", "\n").replace("\r", "\n")
                if header not in s or footer not in s:
                    raise ValueError("Chave pública sem header/footer PGP")

                middle = s.split(header, 1)[1]
                body, _ = middle.split(footer, 1)

                lines = [ln.strip() for ln in body.split("\n")]
                content_chunks = []
                checksum = None

                # regex p/ achar início de “bloco base64” na linha (primeira sequência razoável)
                re_b64_start = re.compile(r"[A-Za-z0-9+/]{5,}")
                re_crc_inline = re.compile(r"(.*?)(?:\s+)?=([A-Za-z0-9+/]{4})\s*$")  # separa '=XXXX' do final

                for raw in lines:
                    if not raw:
                        continue

                    line = raw
                    # Se a linha começa com Version:/Comment:, pode ter payload depois — preserve-o
                    if line.startswith("Version:") or line.startswith("Comment:"):
                        m = re_b64_start.search(line)
                        if not m:
                            # não há payload nesta linha, apenas meta
                            continue
                        line = line[m.start():]  # corta até o começo do payload

                    # Se checksum vier no fim da mesma linha, separe
                    mcrc = re_crc_inline.match(line)
                    if mcrc:
                        line, crc4 = mcrc.group(1), mcrc.group(2)
                        checksum = "={}".format(crc4)

                    # remove espaços internos do payload desta linha
                    line = re.sub(r"\s+", "", line)
                    if not line:
                        continue
                    # mantém só o charset base64 (sem '=' aqui; '=' fica só no checksum)
                    line = re.sub(r"[^A-Za-z0-9+/]", "", line)
                    if line:
                        content_chunks.append(line)

                # junta payload total
                payload = "".join(content_chunks)
                if not payload:
                    raise ValueError("Payload base64 vazio após reparo")

                # rewrap em 64 colunas
                payload_wrapped = "\n".join(payload[i:i+64] for i in range(0, len(payload), 64))

                out = [header, "", payload_wrapped]
                if checksum:
                    out.append(checksum)
                out.append(footer)
                out.append("")  # newline final
                return "\n".join(out)

            # ---- fluxo principal ----
            try:
                # 1) localizar config pelo prefixo atual + gbd_name
                configs = self.parent.get_config(self.prefix)
                alvo = None
                wanted = _norm(gbd_name)
                for cfg in configs:
                    if _norm(str(cfg.get("gbd_name", ""))) == wanted:
                        alvo = cfg
                        break

                if not alvo:
                    print(f"❌ PGP Key Import — GBD='{gbd_name}' | Prefix='{self.prefix}'")
                    print("   Erro: Config não encontrada para este GBD e prefixo.")
                    return

                # 2) decidir fonte da chave e obter o texto
                mode = "local" if key_name else "vault"
                if mode == "local":
                    if not re.match(r'^[\w.\-]+$', key_name or ""):
                        print(f"❌ PGP Key Import — {alvo['gbd_name']} | Prefix={alvo.get('file_prefix')}")
                        print("   Erro: Nome de arquivo inválido.")
                        return
                    local_dir = Path("/Volumes/nie_dev/shared/vl_cadastro_positivo/pyxmlgenerator/config/keys")
                    key_path = local_dir / (key_name or "")
                    if not key_path.exists():
                        print(f"❌ PGP Key Import — {alvo['gbd_name']} | Prefix={alvo.get('file_prefix')}")
                        print(f"   Erro: Arquivo de chave não encontrado: {key_path}")
                        return
                    key_text = key_path.read_text(encoding="utf-8")
                    key_ref  = str(key_path)
                else:
                    secret_name = alvo["gbd_pub_key"]
                    key_text = dbutils.secrets.get("key-vault-secrets", secret_name)
                    if not key_text:
                        print(f"❌ PGP Key Import — {alvo['gbd_name']} | Prefix={alvo.get('file_prefix')}")
                        print(f"   Erro: Secret vazio/inexistente: {secret_name}")
                        return
                    key_ref = secret_name

                # 3) normalizar/validar formato
                key_blob_clean = self._validate_and_clean_pgp_key(key_text, "public")

                # — PRINT 1: sempre após limpeza básica —
                print("\n— KEY BLOB (após _validate_and_clean_pgp_key) —")
                print(key_blob_clean, end="" if key_blob_clean.endswith("\n") else "\n")
                print("— FIM KEY BLOB —\n")

                # 3b) reparo estrito do armor (corrige headers inline e checksum inline)
                key_blob_fixed = _repair_armored_public_key(key_blob_clean)
                print("— KEY BLOB (após reparo estrito do armor) —")
                print(key_blob_fixed, end="" if key_blob_fixed.endswith("\n") else "\n")
                print("— FIM KEY BLOB —\n")

                # 4) importar no keyring temporário e imprimir resumo
                def _try_import(blob: str, label: str):
                    gpg_home = tempfile.mkdtemp()
                    try:
                        gpg = gnupg.GPG(gnupghome=gpg_home)
                        gpg.encoding = 'utf-8'
                        gpg.options = [
                            '--no-tty', '--batch',
                            '--allow-old-cipher-algos',
                            '--allow-weak-key-signatures',
                            '--ignore-time-conflict'
                        ]
                        try:
                            gpg_ver = gpg.version
                        except Exception:
                            gpg_ver = "—"

                        result = gpg.import_keys(blob)
                        ok = bool(result.fingerprints)
                        fp = _fmt_fp(result.fingerprints[0]) if ok else "—"

                        print(f"🔐 PGP Key Import — {alvo['gbd_name']}  |  Prefix: {alvo.get('file_prefix')}  |  {label}")
                        print(f"   Fonte       : {'Arquivo local' if mode=='local' else 'Key Vault'}")
                        print(f"   Key Ref     : {_short_ref(key_ref)}")
                        print(f"   GPG Version : {gpg_ver}")

                        if ok:
                            print(f"   Resultado   : ✅ Import OK")
                            print(f"   Fingerprint : {fp}")
                        else:
                            print(f"   Resultado   : ❌ Falha na importação (fingerprint não retornado)")
                            if getattr(result, 'results', None):
                                txt = result.results[0].get('text') if isinstance(result.results, list) and result.results else None
                                if txt:
                                    print(f"   Detalhe     : {txt}")
                        return ok
                    finally:
                        shutil.rmtree(gpg_home, ignore_errors=True)

                ok_fixed = _try_import(key_blob_fixed, "blob reparado")
                if not ok_fixed:
                    # fallback apenas para diagnóstico
                    _try_import(key_blob_clean, "blob limpo (fallback de debug)")

            except Exception as e:
                print(f"❌ PGP Key Import — {gbd_name} | Prefix={self.prefix}")
                print(f"   Erro: {e}")
                return

        def validate_pgp_key_import(self, gbd_name: str, key_name: Optional[str] = None) -> None:
            """
            Importa APENAS a chave pública do GBD (via Key Vault ou arquivo local) e imprime:
              1) key_blob após _validate_and_clean_pgp_key
              2) (se local) key_blob após clean_old_gpg_key
              3) key_blob após reparo estrito do ASCII armor
              4) resumo da importação (OK/erro, fingerprint, fonte, versão do GPG)
            Não retorna nada.
            """
            # ---- helpers locais (evitam NameError) ----
            import os, re, tempfile, shutil
            from pathlib import Path
            import gnupg

            def _norm(s: str) -> str:
                # normaliza p/ comparação (ignora espaços, /, _, -, e case)
                return re.sub(r'[\s/_-]+', '', (s or '')).casefold()

            def _fmt_fp(fp: Optional[str]) -> str:
                if not fp:
                    return "—"
                fp = fp.replace(" ", "").upper()
                return " ".join(fp[i:i+4] for i in range(0, len(fp), 4))

            def _short_ref(ref: Optional[str]) -> str:
                if not ref:
                    return "—"
                return f".../{os.path.basename(ref)}" if ("/" in ref or "\\" in ref) else ref

            def _repair_armored_public_key(key_text: str) -> str:
                """
                Repara ASCII armor de PUBLIC KEY:
                - remove 'Version:' e 'Comment:' onde estiverem
                - remove todo whitespace do payload
                - rewrap em linhas de 64 chars
                - preserva a linha de checksum (=xxxx), se existir
                """
                header = "-----BEGIN PGP PUBLIC KEY BLOCK-----"
                footer = "-----END PGP PUBLIC KEY BLOCK-----"

                s = (key_text or "").strip().replace("\r\n", "\n").replace("\r", "\n")
                if header not in s or footer not in s:
                    raise ValueError("Chave pública sem header/footer PGP")

                middle = s.split(header, 1)[1]
                body, _ = middle.split(footer, 1)

                lines = [ln.strip() for ln in body.split("\n")]
                content_chunks, checksum = [], None

                for ln in lines:
                    if not ln:
                        continue
                    if ln.startswith("Version:") or ln.startswith("Comment:"):
                        continue  # descarta cabeçalhos deslocados
                    if ln.startswith("="):
                        checksum = ln.strip()
                        continue
                    ln = re.sub(r"\s+", "", ln)  # remove qualquer whitespace interno
                    if ln:
                        content_chunks.append(ln)

                # mantém apenas charset base64
                import re as _re
                payload = _re.sub(r"[^A-Za-z0-9+/]", "", "".join(content_chunks))
                wrapped = "\n".join(payload[i:i+64] for i in range(0, len(payload), 64))

                out = [header, "", wrapped]
                if checksum:
                    out.append(checksum)
                out.append(footer)
                out.append("")  # newline final
                return "\n".join(out)

            # ---- fluxo principal ----
            try:
                # 1) localizar config pelo prefixo atual + gbd_name
                configs = self.parent.get_config(self.prefix)  # lista de dicts
                alvo = None
                wanted = _norm(gbd_name)
                for cfg in configs:
                    if _norm(str(cfg.get("gbd_name", ""))) == wanted:
                        alvo = cfg
                        break

                if not alvo:
                    print(f"❌ PGP Key Import — GBD='{gbd_name}' | Prefix='{self.prefix}'")
                    print("   Erro: Config não encontrada para este GBD e prefixo.")
                    return

                # 2) decidir fonte da chave e obter o texto
                mode = "local" if key_name else "vault"
                if mode == "local":
                    import re as _re2
                    if not _re2.match(r'^[\w.\-]+$', key_name or ""):
                        print(f"❌ PGP Key Import — {alvo['gbd_name']} | Prefix={alvo.get('file_prefix')}")
                        print("   Erro: Nome de arquivo inválido.")
                        return
                    local_dir = Path("/Volumes/nie_dev/shared/vl_cadastro_positivo/pyxmlgenerator/config/keys")
                    key_path = local_dir / (key_name or "")
                    if not key_path.exists():
                        print(f"❌ PGP Key Import — {alvo['gbd_name']} | Prefix={alvo.get('file_prefix')}")
                        print(f"   Erro: Arquivo de chave não encontrado: {key_path}")
                        return
                    key_text = key_path.read_text(encoding="utf-8")
                    key_ref  = str(key_path)
                else:
                    secret_name = alvo["gbd_pub_key"]
                    key_text = dbutils.secrets.get("key-vault-secrets", secret_name)
                    if not key_text:
                        print(f"❌ PGP Key Import — {alvo['gbd_name']} | Prefix={alvo.get('file_prefix')}")
                        print(f"   Erro: Secret vazio/inexistente: {secret_name}")
                        return
                    key_ref = secret_name

                # 3) normalizar/validar formato
                key_blob_clean = self._validate_and_clean_pgp_key(key_text, "public")

                # — PRINT 1: sempre após limpeza básica —
                print("\n— KEY BLOB (após _validate_and_clean_pgp_key) —")
                print(key_blob_clean, end="" if key_blob_clean.endswith("\n") else "\n")
                print("— FIM KEY BLOB —\n")

                # (opcional) compatibilidade extra para chaves antigas (se veio de arquivo local)
                current_blob = key_blob_clean
                if mode == "local":
                    key_blob_local = self.clean_old_gpg_key(key_blob_clean)
                    print("— KEY BLOB (após clean_old_gpg_key para compatibilidade) —")
                    print(key_blob_local, end="" if key_blob_local.endswith("\n") else "\n")
                    print("— FIM KEY BLOB —\n")
                    current_blob = key_blob_local

                # 3b) reparo estrito do armor (corrige espaços internos/headers deslocados e rewrap)
                key_blob_fixed = _repair_armored_public_key(current_blob)
                print("— KEY BLOB (após reparo estrito do armor) —")
                print(key_blob_fixed, end="" if key_blob_fixed.endswith("\n") else "\n")
                print("— FIM KEY BLOB —\n")

                # 4) importar no keyring temporário e imprimir resumo
                gpg_home = tempfile.mkdtemp()
                try:
                    gpg = gnupg.GPG(gnupghome=gpg_home)
                    gpg.encoding = 'utf-8'
                    # opções brandas para chaves antigas
                    gpg.options = [
                        '--no-tty', '--batch',
                        '--allow-old-cipher-algos',
                        '--allow-weak-key-signatures',
                        '--ignore-time-conflict'
                    ]
                    try:
                        gpg_ver = gpg.version
                    except Exception:
                        gpg_ver = "—"

                    result = gpg.import_keys(key_blob_fixed)
                    ok = bool(result.fingerprints)
                    fp = _fmt_fp(result.fingerprints[0]) if ok else "—"

                    print(f"🔐 PGP Key Import — {alvo['gbd_name']}  |  Prefix: {alvo.get('file_prefix')}")
                    print(f"   Fonte       : {'Arquivo local' if mode=='local' else 'Key Vault'}")
                    print(f"   Key Ref     : {_short_ref(key_ref)}")
                    print(f"   GPG Version : {gpg_ver}")

                    if ok:
                        print(f"   Resultado   : ✅ Import OK")
                        print(f"   Fingerprint : {fp}")
                    else:
                        print(f"   Resultado   : ❌ Falha na importação (fingerprint não retornado)")
                        # detalhe curto do GPG, quando houver
                        if getattr(result, 'results', None):
                            txt = result.results[0].get('text') if isinstance(result.results, list) and result.results else None
                            if txt:
                                print(f"   Detalhe     : {txt}")

                finally:
                    shutil.rmtree(gpg_home, ignore_errors=True)

            except Exception as e:
                print(f"❌ PGP Key Import — {gbd_name} | Prefix={self.prefix}")
                print(f"   Erro: {e}")
                return    

       
            """
            Versão simplificada que sempre força o fallback para mostrar "blob limpo (fallback de debug)"
            """
            import os, re, tempfile, shutil
            from pathlib import Path
            import gnupg

            def _norm(s: str) -> str:
                return re.sub(r'[\s/_-]+', '', (s or '')).casefold()

            def _fmt_fp(fp: Optional[str]) -> str:
                if not fp:
                    return "—"
                fp = fp.replace(" ", "").upper()
                return " ".join(fp[i:i+4] for i in range(0, len(fp), 4))

            def _short_ref(ref: Optional[str]) -> str:
                if not ref:
                    return "—"
                return f".../{os.path.basename(ref)}" if ("/" in ref or "\\" in ref) else ref

            def _try_import(blob: str, label: str, alvo: dict, mode: str, key_ref: str):
                gpg_home = tempfile.mkdtemp()
                try:
                    gpg = gnupg.GPG(gnupghome=gpg_home)
                    gpg.encoding = 'utf-8'
                    gpg.options = [
                        '--no-tty', '--batch',
                        '--allow-old-cipher-algos',
                        '--allow-weak-key-signatures',
                        '--ignore-time-conflict'
                    ]
                    try:
                        gpg_ver = gpg.version
                    except Exception:
                        gpg_ver = "—"

                    result = gpg.import_keys(blob)
                    ok = bool(result.fingerprints)
                    fp = _fmt_fp(result.fingerprints[0]) if ok else "—"

                    print(f"🔐 PGP Key Import — {alvo['gbd_name']}  |  Prefix: {alvo.get('file_prefix')}  |  {label}")
                    print(f"   Fonte       : {'Arquivo local' if mode=='local' else 'Key Vault'}")
                    print(f"   Key Ref     : {_short_ref(key_ref)}")
                    print(f"   GPG Version : {gpg_ver}")

                    if ok:
                        print(f"   Resultado   : ✅ Import OK")
                        print(f"   Fingerprint : {fp}")
                    else:
                        print(f"   Resultado   : ❌ Falha na importação (fingerprint não retornado)")
                        if getattr(result, 'results', None):
                            txt = result.results[0].get('text') if isinstance(result.results, list) and result.results else None
                            if txt:
                                print(f"   Detalhe     : {txt}")
                    return ok
                finally:
                    shutil.rmtree(gpg_home, ignore_errors=True)

            # ---- fluxo principal ----
            try:
                # 1) localizar config
                configs = self.parent.get_config(self.prefix)
                alvo = None
                wanted = _norm(gbd_name)
                for cfg in configs:
                    if _norm(str(cfg.get("gbd_name", ""))) == wanted:
                        alvo = cfg
                        break

                if not alvo:
                    print(f"❌ PGP Key Import — GBD='{gbd_name}' | Prefix='{self.prefix}'")
                    print("   Erro: Config não encontrada para este GBD e prefixo.")
                    return

                # 2) obter o texto da chave
                mode = "local" if key_name else "vault"
                if mode == "local":
                    if not re.match(r'^[\w.\-]+$', key_name or ""):
                        print(f"❌ PGP Key Import — {alvo['gbd_name']} | Prefix={alvo.get('file_prefix')}")
                        print("   Erro: Nome de arquivo inválido.")
                        return
                    local_dir = Path("/Volumes/nie_dev/shared/vl_cadastro_positivo/pyxmlgenerator/config/keys")
                    key_path = local_dir / (key_name or "")
                    if not key_path.exists():
                        print(f"❌ PGP Key Import — {alvo['gbd_name']} | Prefix={alvo.get('file_prefix')}")
                        print(f"   Erro: Arquivo de chave não encontrado: {key_path}")
                        return
                    key_text = key_path.read_text(encoding="utf-8")
                    key_ref = str(key_path)
                else:
                    secret_name = alvo["gbd_pub_key"]
                    key_text = dbutils.secrets.get("key-vault-secrets", secret_name)
                    if not key_text:
                        print(f"❌ PGP Key Import — {alvo['gbd_name']} | Prefix={alvo.get('file_prefix')}")
                        print(f"   Erro: Secret vazio/inexistente: {secret_name}")
                        return
                    key_ref = secret_name

                # 3) normalizar/validar formato - aplicar mesma formatação para ambos os casos
                key_blob_clean = self._validate_and_clean_pgp_key(key_text, "public")
                
                # Se é vault, aplicar limpeza específica para corrigir formatação
                if mode == "vault":
                    lines = key_blob_clean.split('\n')
                    fixed_lines = []
                    
                    # regex para detectar dados base64 (sequências longas de A-Z, a-z, 0-9, +, /)
                    re_b64_data = re.compile(r'[A-Za-z0-9+/]{20,}')
                    
                    for line in lines:
                        line = line.strip()
                        
                        # Headers e footers PGP
                        if line.startswith('-----BEGIN') or line.startswith('-----END'):
                            fixed_lines.append(line)
                            continue
                        
                        # Linhas vazias
                        if not line:
                            fixed_lines.append(line)
                            continue
                        
                        # Checksum (começa com =)
                        if line.startswith('='):
                            fixed_lines.append(line)
                            continue
                        
                        # Version e Comment podem ter dados grudados
                        if line.startswith('Version:') or line.startswith('Comment:'):
                            # Procurar se há dados base64 grudados na mesma linha
                            match = re_b64_data.search(line)
                            if match:
                                # Separar a parte do comment/version dos dados
                                comment_part = line[:match.start()].strip()
                                data_part = line[match.start():].strip()
                                
                                # Adicionar comment limpo
                                fixed_lines.append(comment_part)
                                
                                # Se havia dados grudados, adicionar linha vazia e depois os dados
                                if data_part:
                                    # Verificar se não há linha vazia antes de adicionar
                                    if fixed_lines and fixed_lines[-1].strip():
                                        fixed_lines.append('')
                                    fixed_lines.append(data_part)
                            else:
                                # Comment/Version normal, sem dados grudados
                                fixed_lines.append(line)
                            continue
                        
                        # Dados base64: remover espaços internos e quebras incorretas
                        clean_line = re.sub(r'\s+', '', line)
                        if clean_line and re_b64_data.match(clean_line):
                            fixed_lines.append(clean_line)
                        else:
                            # Outras linhas (como nomes, emails)
                            fixed_lines.append(line)
                    
                    # Garantir linha vazia após comments e antes dos dados, como na versão local
                    final_lines = []
                    need_blank = False
                    
                    for i, line in enumerate(fixed_lines):
                        if line.startswith('Comment:') and i < len(fixed_lines) - 1:
                            final_lines.append(line)
                            # Se a próxima linha não está vazia e não é outro comment, adicionar linha vazia
                            next_line = fixed_lines[i + 1] if i + 1 < len(fixed_lines) else ""
                            if next_line.strip() and not next_line.startswith('Comment:'):
                                need_blank = True
                        elif need_blank and line.strip() and not line.startswith('Comment:'):
                            final_lines.append('')
                            final_lines.append(line)
                            need_blank = False
                        else:
                            final_lines.append(line)
                    
                    # Reconstruir com formatação correta
                    key_blob_clean = '\n'.join(final_lines)
                    if not key_blob_clean.endswith('\n'):
                        key_blob_clean += '\n'

                # — PRINT 1: blob limpo —
                print("\n— KEY BLOB (após _validate_and_clean_pgp_key) —")
                print(key_blob_clean, end="" if key_blob_clean.endswith("\n") else "\n")
                print("— FIM KEY BLOB —\n")

                # 4) Imprimir a chave exatamente como será importada
                print("\n— CHAVE EXATAMENTE COMO ESTÁ SENDO IMPORTADA —")
                print(repr(key_blob_clean))
                print("— FIM DA CHAVE —\n")

                # 5) Importar diretamente com o blob limpo
                _try_import(key_blob_clean, "blob limpo (fallback de debug)", alvo, mode, key_ref)

            except Exception as e:
                print(f"❌ PGP Key Import — {gbd_name} | Prefix={self.prefix}")
                print(f"   Erro: {e}")
                return

            """
            Função simples para testar importação da chave CADPOS-SERASA-PUB-KEY-PGP-TEST
            """
            import tempfile, shutil
            import gnupg

            def _fmt_fp(fp: Optional[str]) -> str:
                if not fp:
                    return "—"
                fp = fp.replace(" ", "").upper()
                return " ".join(fp[i:i+4] for i in range(0, len(fp), 4))

            def _try_import(blob: str, label: str):
                gpg_home = tempfile.mkdtemp()
                try:
                    gpg = gnupg.GPG(gnupghome=gpg_home)
                    gpg.encoding = 'utf-8'
                    gpg.options = [
                        '--no-tty', '--batch',
                        '--allow-old-cipher-algos',
                        '--allow-weak-key-signatures',
                        '--ignore-time-conflict'
                    ]
                    try:
                        gpg_ver = gpg.version
                    except Exception:
                        gpg_ver = "—"

                    result = gpg.import_keys(blob)
                    ok = bool(result.fingerprints)
                    fp = _fmt_fp(result.fingerprints[0]) if ok else "—"

                    print(f"🔐 PGP Key Import Test — {label}")
                    print(f"   Secret      : CADPOS-SERASA-PUB-KEY-PGP-TEST")
                    print(f"   GPG Version : {gpg_ver}")

                    if ok:
                        print(f"   Resultado   : ✅ Import OK")
                        print(f"   Fingerprint : {fp}")
                    else:
                        print(f"   Resultado   : ❌ Falha na importação")
                        if getattr(result, 'results', None):
                            txt = result.results[0].get('text') if isinstance(result.results, list) and result.results else None
                            if txt:
                                print(f"   Detalhe     : {txt}")
                    return ok
                finally:
                    shutil.rmtree(gpg_home, ignore_errors=True)

            try:
                # 1) Obter a chave do Key Vault
                secret_name = "CADPOS-SERASA-PUB-KEY-PGP-TEST"
                key_text = dbutils.secrets.get("key-vault-secrets", secret_name)
                
                if not key_text:
                    print(f"❌ PGP Key Import Test")
                    print(f"   Erro: Secret vazio/inexistente: {secret_name}")
                    return

                # 2) Não imprimir a chave bruta (seria [REDACTED])
                print(f"\n✅ Secret obtida com sucesso: {secret_name}")
                print(f"   Tamanho: {len(key_text)} caracteres\n")

                # 3) Tentar importar direto sem processamento
                _try_import(key_text, "CADPOS-SERASA Test (chave bruta)")

            except Exception as e:
                print(f"❌ PGP Key Import Test")
                print(f"   Erro: {e}")
                return


            """
            Usos suportados:
              - validate_pgp_key_import(key_blob, gpg, **kw)
              - validate_pgp_key_import(key_blob=..., gpg=..., **kw)
              - validate_pgp_key_import(key_name='arquivo.asc', gbd_name='...', **kw)

            Somente imprime o bloco PGP PUBLIC KEY quando o sucesso vier do "blob limpo (fallback de debug)".
            Retorna o primeiro fingerprint ou None.
            """
            # extrair fontes possíveis
            key_blob = None
            gpg = None

            # posicionais (compat antiga)
            if len(args) >= 1:
                key_blob = args[0]
            if len(args) >= 2:
                gpg = args[1]

            # kwargs
            key_blob = kwargs.get("key_blob", key_blob)
            gpg = kwargs.get("gpg", gpg)
            key_name = kwargs.get("key_name")
            keys_dir = getattr(self, "keys_dir", None)  # se você mantiver isso na classe

            # se não tiver blob, tenta arquivo
            if key_blob is None and key_name:
                key_blob = self._load_key_blob_from_file(key_name, keys_dir)

            if not key_blob:
                # nada para importar
                return None

            gpg = self._ensure_gpg(gpg)

            # 1) separar blocos
            blocks = self._extract_public_blocks(key_blob) or (
                [key_blob] if ("-----BEGIN PGP PUBLIC KEY BLOCK-----" in key_blob and
                               "-----END PGP PUBLIC KEY BLOCK-----" in key_blob) else []
            )

            # 2) reparo estrito (não imprime)
            for b in blocks:
                repaired = self._strict_repair(b)
                res = gpg.import_keys(repaired)
                fps = getattr(res, "fingerprints", None) or []
                if fps:
                    return fps[0]

            # 3) blob limpo (fallback de debug) — imprime em caso de sucesso
            for b in blocks:
                cleaned = self._clean_basic(b)
                res = gpg.import_keys(cleaned)
                fps = getattr(res, "fingerprints", None) or []
                if fps:
                    print(cleaned.strip() + ("\n" if not cleaned.endswith("\n") else ""))
                    return fps[0]

            # 4) original cru (não imprime)
            for b in blocks:
                res = gpg.import_keys(b)
                fps = getattr(res, "fingerprints", None) or []
                if fps:
                    return fps[0]

            return None

    class Parameters:
        """
        Classe aninhada para agrupar os parâmetros fixos utilizados na configuração.
        """
        class FilePrefix(str, Enum):
            """
            Enumeração dos prefixos de arquivo válidos.
            """
            FILE_103 = "ACPT103"
            FILE_107 = "ACPT107"
            FILE_109 = "ACPT109"
            FILE_110 = "ACPT110"
            FILE_111 = "ACPT111"
            FILE_112 = "ACPT112"
            FILE_113 = "ACPT113"
            FILE_115 = "ACPT115"

        class IdFluxo(int, Enum):
            """
            Enumeração dos IDs de fluxo correspondentes.
            """
            FILE_103 = 1
            FILE_107 = 2
            FILE_109 = 3
            FILE_110 = 4
            FILE_111 = 5
            FILE_112 = 6
            FILE_113 = 7
            FILE_115 = 8

            @classmethod
            def from_file_prefix(cls, file_prefix: 'Parameters.FilePrefix') -> int:
                """
                Obtém o IdFluxo correspondente ao FilePrefix.
                
                Args:
                    file_prefix: Instância de FilePrefix
                    
                Returns:
                    int: O IdFluxo correspondente
                """
                return cls[file_prefix.name].value

        class CNPJ(int, Enum):
            """
            Enum para identificação dos CNPJs dos bureaus (GBDs).
            Pode ser usado para filtrar configurações e geração de XMLs.
            """
            CNPJ_61856571001350 = 1  # COMGÁS
            CNPJ_11725176000127 = 2  # BOA VISTA/EQUIFAX
            CNPJ_29341643000180 = 3  # SPC BRASIL
            CNPJ_62173620000180 = 4  # SERASA
            CNPJ_28042871000197 = 5  # QUOD
            CNPJ_03870719000171 = 6  # TRANSUNION

            @classmethod
            def from_cnpj(cls, cnpj: str) -> 'XMLGeneratorUtility.Parameters.CNPJ':
                mapping = {
                    '61856571001350': cls.CNPJ_61856571001350,
                    '11725176000127': cls.CNPJ_11725176000127,
                    '29341643000180': cls.CNPJ_29341643000180,
                    '62173620000180': cls.CNPJ_62173620000180,
                    '28042871000197': cls.CNPJ_28042871000197,
                    '03870719000171': cls.CNPJ_03870719000171,
                }
                if cnpj in mapping:
                    return mapping[cnpj]
                raise ValueError(f'CNPJ não mapeado: {cnpj}')

            @classmethod
            def from_value(cls, value: int) -> 'XMLGeneratorUtility.Parameters.CNPJ':
                for member in cls:
                    if member.value == value:
                        return member
                raise ValueError(f'Valor não encontrado no Enum CNPJ: {value}')

            def get_cnpj_str(self) -> str:
                return self.name.replace("CNPJ_", "")

            def get_gbd_name(self) -> str:
                names = {
                    self.CNPJ_61856571001350: "COMGÁS",
                    self.CNPJ_11725176000127: "BOA VISTA/EQUIFAX",
                    self.CNPJ_29341643000180: "SPC BRASIL",
                    self.CNPJ_62173620000180: "SERASA",
                    self.CNPJ_28042871000197: "QUOD",
                    self.CNPJ_03870719000171: "TRANSUNION",
                }
                return names.get(self, "DESCONHECIDO")
        
        class Schemas(Enum):
            """
            Schema das tabelas sdx | raw | trusted | refined.
            """           
            SCHEMA  = "sdx_eng_dados" 

        class Tables(Enum):
            """
            Enumeração das tabelas de configuração válidas.
            """          
            #CONFIG          = f"{LoaderConstants.DEFAULT_CATALOG}.{Parameters.Schemas.SCHEMA.value}.cadpos_parametros_configuracao"
            CONFIG          = f"{LoaderConstants.DEFAULT_CATALOG}.sdx_eng_dados.cadpos_parametros_configuracao"
            BATCH_NUMBER    = f"{LoaderConstants.DEFAULT_CATALOG}.cadpos_parametros_configuracao"
            LOG_EVENTO      = "dbo.TB_CADPOS_LOG_EVENTO" 

        class DBConnection: 
            def __init__(self, spark):
                self.spark = spark
                # Para produção - descomente as linhas abaixo:
                self.jdbc_url = dbutils.secrets.get(
                    scope="key-vault-secrets", key="SQL-DB-CADASTRO-POSITIVO-CONNECTION-STRING"
                )
                self.username = dbutils.secrets.get(
                    scope="key-vault-secrets", key="SQL-DB-CADASTRO-POSITIVO-USERNAME"
                )
                self.password = dbutils.secrets.get(
                    scope="key-vault-secrets", key="SQL-DB-CADASTRO-POSITIVO-PASSWORD"
                )

                
                self.jdbc_properties = {
                    "user": self.username,
                    "password": self.password,
                    "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver"
                }

            def _get_batch_number(self, arquivo, destinatario=None):
                query = f"""
                    (SELECT TOP 1 ID_LOG, NR_REMESSA, NM_ARQUIVO
                    FROM [dbo].[TB_CADPOS_LOG_EVENTO]
                    WHERE 1=1
                    AND FK_ID_FLUXO = {arquivo}
                    AND FK_DESC_DESTINATARIO = {destinatario}
                    ORDER BY ID_LOG DESC) AS subquery
                """

                try:
                    df = self.spark.read.jdbc(
                        url=self.jdbc_url,
                        table=query,
                        properties=self.jdbc_properties
                    )

                    if not df.isEmpty():
                        result = df.first()
                        return result["NR_REMESSA"]
                    else:
                        return None

                except Exception as e:
                    print(f"Erro ao executar a consulta JDBC: {e}")
                    return None
                
            def _insert_log(self, **kwargs):
                """
                Insere um log de execução na tabela de eventos no SQL Server.
                """
                #print("Inserindo logs...")
                try:
                    from pyspark.sql.types import StructType, StructField, IntegerType, LongType, StringType, TimestampType
                    
                    log_schema = StructType([
                        StructField("FK_CD_EVENTO", IntegerType(), True),
                        StructField("NR_REMESSA", LongType(), True),
                        StructField("NR_SEQUENCIAL", StringType(), True),
                        StructField("NM_ARQUIVO", StringType(), True),
                        StructField("FK_DESC_EMISSOR", IntegerType(), True),
                        StructField("FK_DESC_DESTINATARIO", IntegerType(), True),
                        StructField("FK_ID_FLUXO", IntegerType(), True),
                        StructField("FK_CD_STATUS_PROCESSO", IntegerType(), True),
                        StructField("FK_ID_STATUS", IntegerType(), True),
                        StructField("FK_CD_ERRO", IntegerType(), True),
                        StructField("DT_RECEBIMENTO", TimestampType(), True),
                        StructField("DT_GERACAO", TimestampType(), True),
                        StructField("ORIGEM", StringType(), True)
                    ])

                    log_data_dicts = [kwargs]
                    df_log = self.spark.createDataFrame(log_data_dicts, schema=log_schema)

                    df_log.write.jdbc(
                        url=self.jdbc_url,
                        table="dbo.TB_CADPOS_LOG_EVENTO",
                        mode="append",
                        properties=self.jdbc_properties
                    )
                    #print("✅ Registro de log inserido com sucesso!")

                except Exception as e:
                    print("❌ Erro ao inserir registro de log via JDBC:")
                    traceback.print_exc()

            def _log_registry(self, log_entry):
                """
                Registra as informações de envio na tabela de log.
                """
                if isinstance(log_entry, dict):
                    log_entry = [log_entry]

                for entry in log_entry:
                    self._insert_log(**entry)

    def zip_file(self, xml_bytes: bytes, output_dir: str) -> None:
        """
        Cria um arquivo ZIP contendo o XML.
        """
        try:
            zip_buffer = BytesIO()

            filename = os.path.basename(os.path.normpath(output_dir))
            # zip_filename = filename.replace('.zip', '.xml')

            with zipfile.ZipFile(zip_buffer, 'w', zipfile.ZIP_DEFLATED) as zipf:
                zipf.writestr(filename, xml_bytes)
            # Obtém o último segmento após '/' de output_dir
            #zip_path = os.path.join(output_dir, zip_filename)
            zip_path = os.path.join(output_dir)
            with open(zip_path, 'wb') as f:
                f.write(zip_buffer.getvalue())
        except Exception as e:
            logger.error(f"❌ Erro ao criar arquivo ZIP: {e}")

    @staticmethod
    def unzip_file(zip_path: str, output_dir: str) -> None:
        """
        Descompacta um arquivo ZIP para o diretório de destino.
        """
        if not os.path.exists(zip_path):
            print(f"Erro: O arquivo ZIP {zip_path} não existe.")
            return

        if not os.path.exists(output_dir):
            os.makedirs(output_dir)

        try:
            with zipfile.ZipFile(zip_path, 'r') as zipf:
                zipf.extractall(output_dir)
                print(f"Conteúdo extraído para: {output_dir}")
        except zipfile.BadZipFile:
            print(f"Erro: O arquivo {zip_path} não é um arquivo ZIP válido.")
        except Exception as e:
            print(f"Erro ao descompactar: {e}")

    def validate_xml(self, xml_bytes: bytes, structure: str) -> Tuple[bool, str]:
        """
        Valida o XML contra o XSD utilizando o modo lazy (streaming),
        evitando erros de limite de elementos em XMLs grandes
        """
        logger.info(f">>>> Inicio do validate_xml <<<<")

        files_config = self.config["parameters"]["files"]
        file_details = files_config.get(structure)

        if not file_details:
            return False, f"Estrutura {structure} não configurada."

        xsd_path = file_details["xsd_path"]

        try:
            
            logger.info(f"⏳ Carregando e compilando o XSD em modo lazy | schema = xmlschema.XMLSchema(xsd_path)")
            schema = xmlschema.XMLSchema(xsd_path)
            logger.info(f"✅ XSD {xsd_path} carregado com sucesso")

            logger.info(f"⏳ Criando XMLResource em modo lazy (streaming)")
            resource = XMLResource(BytesIO(xml_bytes), lazy=True)
            logger.info(f"✅ XMLResource criado com sucesso")

            logger.info(f"⏳ Iniciando validação XML contra o XSD (modo lazy)")
            ok = schema.is_valid(resource)
            logger.info(f"✅ Validação XML contra o XSD concluída")

            if ok:
                logger.info(f"✅ XML válido para estrutura {structure}")
                logger.info(f">>>> Fim do validate_xml <<<<")
                return True, "XML válido"

            resource = XMLResource(BytesIO(xml_bytes), lazy=True)
            for err in schema.iter_errors(resource):
                msg = f"Erro de validação XML: {err.message}"
                logger.warning(msg)
                return False, msg 

            return False, "XML inválido (erro não especificado)"

        except Exception as e:
            msg = f"Erro de validação (xmlschema): {e}"
            logger.error(msg)
            return False, msg

    def validate_xml_old(self, xml_bytes: bytes, structure: str) -> Tuple[bool, str]:
        """
        Valida o XML contra o XSD.
        """
        try:
            
            # Carrega os validadores XSD se ainda não foram carregados
            if not hasattr(self, 'xsd_validators'):
                self.xsd_validators = {}
                files_config = self.config["parameters"]["files"]
                
                for file_prefix, file_details in files_config.items():
                    xsd_path = file_details["xsd_path"]
                    try:
                        if os.path.exists(xsd_path):
                            with open(xsd_path, "rb") as f:
                                schema_doc = etree.parse(f)
                                self.xsd_validators[file_prefix] = etree.XMLSchema(schema_doc)
                            #print(f"Validador XSD para {file_prefix} carregado.")
                        else:
                            raise ValueError(f"XSD não encontrado: {xsd_path}")
                    except Exception as e:
                        raise ValueError(f"Erro ao carregar XSD {file_prefix}: {str(e)}")
            
            # Valida o XML
            logger.info(f"⏳ Inicio da conversão de bytes para um objeto de árvore XML | xml_doc = etree.fromstring(xml_bytes)")
            xml_doc = etree.fromstring(xml_bytes)
            logger.info(f"✅ Conversão realizada com sucesso")
            
            validator = self.xsd_validators.get(structure)
            
            if validator is None:
                return False, f"Validador para {structure} não encontrado."
            
            logger.info(f"⏳ Inicio da validação XML contra o XSD {xsd_path} | validator.assertValid(xml_doc)")
            validator.assertValid(xml_doc)
            logger.info(f"✅ Validação XML contra o XSD finalizada")

            return True, "XML válido"
        except Exception as ex:
            return False, str(ex)

    def build_dated_path(self, _dir: str, filename: str) -> Path:
        """
        Retorna um Path no formato: _dir/YYYY-MM-DD/filename.
        Garante que a pasta YYYY-MM-DD exista (cria se necessário).
        """
        
        data_str = datetime.now(pytz.timezone("America/Sao_Paulo")).strftime("%Y-%m-%d")
        dated_dir = Path(_dir) / data_str
        dated_dir.mkdir(parents=True, exist_ok=True)

        return dated_dir / filename
    
    def build_path(self, _dir: str, filename: str) -> Path:
        """
        Retorna um Path concatenando o diretório e o arquivos
        """
        dated_dir = Path(_dir)
        return dated_dir / filename
    
    def build_str_dated_path(self, _dir: str) -> str:
        """
        Retorna uma string no formato: _dir/YYYY-MM-DD/filename.
        """
        data_str = datetime.now(pytz.timezone("America/Sao_Paulo")).strftime("%Y-%m-%d")
        dated_dir = f"{_dir}{data_str}"
        return dated_dir

    @staticmethod
    def export_error() -> None:
        erro_formatado = traceback.format_exc()
        print("Ocorreu um erro na execução do notebook:")
        print(erro_formatado)
        
        # Para produção - descomente a linha abaixo:
        # mensagem_erro = {"status": "Falha", "erro": erro_formatado}
        # dbutils.notebook.exit(json.dumps(mensagem_erro))

    def load_config(self, config_table: str) -> dict:
        """
        Carrega configurações da tabela em estrutura hierárquica otimizada.
        """
        df_config = self.spark.table(config_table)
        
        # Estrutura principal
        parameters = {}
        
        # 1.1 common - Valores globais
        sample_row = df_config.first()
        parameters["common"] = {
            "source_cnpj": sample_row["NR_CNPJ_SOURCE_FILE_PREFIX"],
            "source_pub_key": sample_row["DS_CRYPTO_PUB_KEY_FOR_GBD"],
            "source_pvt_key": sample_row["DS_CRYPTO_PVT_KEY_FOR_GBD"],
            "source_pwd_pvt_key": sample_row["DS_CRYPTO_PWD_PVT_KEY_FOR_GBD"]
        }
        
        # 1.2 target_cnpj - Agrupando por CNPJ + GBD + SG_FILE_PREFIX
        parameters["target_cnpj"] = []
        unique_targets = {}
        
        for row in df_config.collect():
            cnpj   = row["NR_CNPJ_TARGET_FILE_PREFIX"]
            gbd    = row["NM_GBD"]
            prefix = row["SG_FILE_PREFIX"]

            key = f"{cnpj}_{gbd}_{prefix}"
            
            if key not in unique_targets:
                unique_targets[key] = {
                    "cnpj":                        cnpj,
                    "gbd_name":                    gbd,
                    "file_prefix":                 prefix,
                    "gbd_pub_key":                 row["DS_CRYPTO_PUB_KEY_FROM_GBD"],
                    "pgp_input_long_dir":          row["DS_PGP_INPUT_LONG_DIR"],
                    "pgp_input_short_dir":         row["DS_PGP_INPUT_SHORT_DIR"],
                    "pgp_output_long_dir":         row["DS_PGP_OUTPUT_LONG_DIR"],
                    "pgp_output_short_dir":        row["DS_PGP_OUTPUT_SHORT_DIR"],
                    "xml_output_long_dir":         row["DS_XML_OUTPUT_LONG_DIR"],
                    "xml_output_short_dir":        row["DS_XML_OUTPUT_SHORT_DIR"],
                    "xml_input_long_dir":          row["DS_XML_INPUT_LONG_DIR"],
                    "xml_input_short_dir":         row["DS_XML_INPUT_SHORT_DIR"],
                    "zip_output_long_dir":         row["DS_ZIP_OUTPUT_LONG_DIR"],
                    "zip_output_short_dir":        row["DS_ZIP_OUTPUT_SHORT_DIR"],
                    "zip_input_long_dir":          row["DS_ZIP_INPUT_LONG_DIR"],
                    "zip_input_short_dir":         row["DS_ZIP_INPUT_SHORT_DIR"],
                    "pgp_output_long_dir_adf":     row["DS_PGP_OUTPUT_LONG_DIR_ADF"],
                    "pgp_input_long_dir_adf":     row["DS_PGP_INPUT_LONG_DIR_ADF"]
                }
        
        parameters["target_cnpj"] = list(unique_targets.values())
               
        # 1.3 files - Detalhes de cada prefixo de arquivo
        parameters["files"] = {}
        unique_prefixes = {}
        
        for row in df_config.collect():
            prefix = row["SG_FILE_PREFIX"]
            if prefix not in unique_prefixes:
                unique_prefixes[prefix] = {
                    "xsd_path":        row["DS_XSD_PATH"],
                    "max_rows":        row["QT_MAX_ROWS"],
                    "max_zip_size_mb": row["QT_MAX_ZIP_SIZE_MB"],
                    "output_dir":      row["DS_OUTPUT_DIR"],
                    "error_dir":       row["DS_ERROR_DIR"],
                    "json_error_dir":  row["DS_JSON_ERROR_DIR"],
                }
        
        parameters["files"] = unique_prefixes
        
        config = {"parameters": parameters}
        self.config = config
        
        print(
            f"Configuração carregada com sucesso. "
            f"{len(parameters['target_cnpj'])} combinações CNPJ+GBD+Prefix e {len(parameters['files'])} estruturas de arquivo."
        )

        # config_path = "/Volumes/nie_dev/shared/vl_cadastro_positivo/pyxmlgenerator/config/config.json"
        # with open(config_path, 'w') as config_file:
        #     json.dump(config, config_file)

        return config
    
    def validate_filename(self, filename: str, structure_prefix: str) -> bool:
        """
        Valida um nome de arquivo que segue um padrão fixo com um prefixo variável.
        """
        core_pattern = r'_(\d{8})_(\d{8})_(\d{8})_(\d{5})$'
        full_pattern = rf'^{re.escape(structure_prefix)}{core_pattern}'
        return bool(re.search(full_pattern, filename))
    
    def generate_unique_batch_number(self, prefix, log_parameters: list = None, 
                                   destinatario=None, new_batch_number: bool = True) -> Optional[int]:
        """
        Retorna um número de lote único (batch number) com 9 dígitos.
        """
        conn = XMLGeneratorUtility.Parameters.DBConnection(self.spark)
        
        if new_batch_number:
            if log_parameters:
                conn._log_registry(log_parameters)
            return None
        else:
            try:
                batch_number = conn._get_batch_number(prefix, destinatario)
                if batch_number:
                    print(f"Número de remessa recuperado da tabela para arquivo {prefix}: {batch_number}")
                    return batch_number
                else:
                    raise ValueError(f"Nenhum número de remessa encontrado na tabela para o arquivo {prefix}.")
            except Exception as e:
                print(f"Erro ao recuperar o número de remessa para o arquivo {prefix}: {e}")
                raise e

    def load_xsd_validators(self, config: dict) -> dict:
        """
        Carrega os validadores XSD para cada prefixo de arquivo na configuração.
        """
        validators = {}
        files_config = config["parameters"]["files"]
        
        for file_prefix, file_details in files_config.items():
            xsd_path = file_details["xsd_path"]
            try:
                if os.path.exists(xsd_path):
                    from lxml import etree
                    with open(xsd_path, "rb") as f:
                        schema_doc = etree.parse(f)
                        validators[file_prefix] = etree.XMLSchema(schema_doc)
                    print(f"Validador XSD para {file_prefix} carregado.")
                else:
                    print(f"XSD não encontrado: {xsd_path}")
            except Exception as e:
                print(f"Erro ao carregar XSD {file_prefix}: {str(e)}")
        
        return validators
    
    def generate_error_info(self, filename: str, message: str, unique_batch_number: str) -> dict:
        """
        Gera um dicionário com informações de erro.
        
        :param filename: Nome do arquivo que causou o erro
        :param message: Mensagem de erro
        :param unique_batch_number: Número único do lote
        :return: Dicionário com as informações de erro
        """
        # Obtém o nome da classe e função onde a chamada foi feita
        class_name = self.__class__.__name__
        method_name = inspect.currentframe().f_back.f_code.co_name
        origem = f"/{class_name}/{method_name}"
        
        tz = pytz.timezone("America/Sao_Paulo")
        timestamp = datetime.now(tz).strftime("%Y-%m-%d %H:%M:%S")
        
        return {
            "filename": filename,
            "error": message,
            "timestamp": timestamp,
            "batch_number": unique_batch_number,
            "origem": origem
        }

    def extract_relative_path(self, full_path: str) -> str:
        """
        Recebe um caminho absoluto e retorna a substring começando logo após a pasta "output".
        Se "output" não for encontrado, retorna o full_path original.

        Exemplo:
            entrada:
            "/Volumes/nie_dev/shared/vl_cadastro_positivo/pyxmlgenerator/output/"
            "ACPT109/serasa/xml/2025-08-03/"
            "ACPT109_61856571_62173620_20250803_00001.xml"

            saída:
            "/ACPT109/serasa/xml/2025-08-03/"
            "ACPT109_61856571_62173620_20250803_00001.xml"
        """
        parts = Path(full_path).parts
        try:
            # encontra o índice da pasta "output"
            idx = next((i for i, p in enumerate(parts) if p in {"output", "input", "logs"}), None)
            if idx is None:
                raise ValueError
            # monta e retorna o caminho relativo com barra inicial
            return "/" + "/".join(parts[idx + 1 :])
        except ValueError:
            # se "output" não existir, retorna o caminho original
            return full_path
        
    def get_new_unique_batch_number(self) -> str:
        """
        Gera um número único de batch baseado na data/hora atual.
        
        Formato: yyMMddHHm (9 dígitos)
        - yy: Ano (2 dígitos)
        - MM: Mês (2 dígitos)
        - dd: Dia (2 dígitos)
        - HH: Hora (2 dígitos, formato 24h)
        - m: Primeiro dígito do minuto (1 dígito)
        
        Returns:
            str: Número único do batch no formato yyMMddHHm
        
        Examples:
            # Para 2026-01-19 18:45:32
            >>> batch_number = self.get_new_unique_batch_number()
            >>> print(batch_number)
            '260119184'
            
            # Para 2026-03-25 09:12:00
            >>> batch_number = self.get_new_unique_batch_number()
            >>> print(batch_number)
            '260325091'
        """
        now = datetime.now()
        return now.strftime("%y%m%d%H") + str(now.minute // 10)


# COMMAND ----------

# TIPO CLIENTE
def client_type_udf(cnpj: str, cpf: str) -> int:
    def sanitize(doc):
        return re.sub(r"[^0-9]", "", doc or "")

    cnpj_digits = sanitize(cnpj)
    cpf_digits = sanitize(cpf)

    cnpj_valid = len(cnpj_digits) == 14 and cnpj_digits != "0" * 14
    cpf_valid = len(cpf_digits) == 11 and cpf_digits != "0" * 11

    if cnpj_valid and cpf_valid:
        return 2  # Ambos válidos
    elif cpf_valid:
        return 1  # Apenas CPF válido
    elif cnpj_valid:
        return 2  # Apenas CNPJ válido
    else:
        return 3  # Nenhum válido
    
client_type = udf(client_type_udf, IntegerType())

# IDENTIFICAÇÃO DO CLIENTE (CPF OU CNPJ)
def client_id_udf(cnpj: str, cpf: str) -> str:
    def sanitize(doc):
        return re.sub(r"[^0-9]", "", doc or "")

    def lpad(doc, length):
        return doc.zfill(length)  # Preenche com zeros à esquerda

    cnpj_digits = sanitize(cnpj)
    cpf_digits = sanitize(cpf)

    cnpj_valid = len(cnpj_digits) == 14 and cnpj_digits != "0" * 14
    cpf_valid = len(cpf_digits) == 11 and cpf_digits != "0" * 11

    if cnpj_valid and cpf_valid:
        return lpad(cnpj_digits, 14)  # Prioriza CNPJ
    elif cpf_valid:
        return lpad(cpf_digits, 11)
    elif cnpj_valid:
        return lpad(cnpj_digits, 14)
    else:
        return "0"
    
# Registra a função como UDF
client_id = udf(client_id_udf, StringType())

# COMMAND ----------

# DBTITLE 1,Funções de Validação de Documento do Cliente
# VALIDA CPF
def validate_cpf(cpf: str) -> bool:
    cpf = re.sub(r"[^0-9]", "", cpf or "")
    if len(cpf) != 11 or cpf == cpf[0] * 11:
        return False

    # Cálculo dos dígitos verificadores
    for i in [9, 10]:
        # soma = sum(int(cpf[num]) * ((i + 1) - num) for num in range(0, i))
        soma = builtins.sum(int(cpf[num]) * ((i + 1) - num) for num in range(0, i))
        digito = (soma * 10 % 11) % 10
        if digito != int(cpf[i]):
            return False

    return True

# VALIDA CNPJ
def validate_cnpj(cnpj: str) -> bool:
    cnpj = re.sub(r"[^0-9]", "", cnpj or "")
    if len(cnpj) != 14 or cnpj == cnpj[0] * 14:
        return False

    pesos_1 = [5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2]
    pesos_2 = [6] + pesos_1

    # soma1 = sum(int(cnpj[i]) * pesos_1[i] for i in range(12))
    soma1 = builtins.sum(int(cnpj[i]) * pesos_1[i] for i in range(12))
    dig1 = (soma1 % 11)
    dig1 = 0 if dig1 < 2 else 11 - dig1

    # soma2 = sum(int(cnpj[i]) * pesos_2[i] for i in range(13))
    soma2 = builtins.sum(int(cnpj[i]) * pesos_2[i] for i in range(13))
    dig2 = (soma2 % 11)
    dig2 = 0 if dig2 < 2 else 11 - dig2

    return cnpj[-2:] == f"{dig1}{dig2}"

# FUNÇÃO PRINCIPAL
def validate_doc_udf(tp_cli: int, id_cli: str) -> bool:
    """
    tp_cli:
        1 = CPF
        2 = CNPJ
        3 = inválido
    id_cli:
        documento sanitizado retornado por client_id
    """
    if tp_cli == 1:
        return validate_cpf(id_cli)
    elif tp_cli == 2:
        return validate_cnpj(id_cli)
    else:
        return False  # Caso nenhum válido

validate_doc = udf(validate_doc_udf, BooleanType())

# COMMAND ----------

# FUNÇÃO QUE CRIA E CARREGA TABELA VAZIA BASEADA NO ESQUEMA FORNECIDO, PREVISTO PARA A PRIMEIRA EXECUÇÃO.
def create_table_if_not_exists(spark_session, nome_tabela, esquema):
    """
    Verifica se uma tabela existe. Se não, cria uma tabela Delta vazia com o esquema fornecido.
    """
    try:
        spark_session.sql(f"DESCRIBE TABLE {nome_tabela}")
        print(f"Tabela '{nome_tabela}' já existe. Nenhuma ação necessária.")
    except AnalysisException as e:
        if e.getErrorClass() == "TABLE_OR_VIEW_NOT_FOUND":
            print(f"Tabela '{nome_tabela}' não encontrada. Criando tabela Delta vazia...")
            # Cria a tabela usando um DataFrame vazio com o esquema correto
            df_vazio = spark_session.createDataFrame([], schema=esquema)
            df_vazio.write.format("delta").mode("overwrite").saveAsTable(nome_tabela)
            print(f"Tabela '{nome_tabela}' criada com sucesso.")
        else:
            raise e

# COMMAND ----------

class CadPosTables:
    '''Centraliza todos os schemas das tabelas do Projeto'''
    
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

# SCHEMA DA TABELA ACPT113 RAW (CONTESTAÇÕES)
    TB_CADPOS_ACPT113_RAW = {
        "name": "tb_cadpos_acpt113_raw",
        "schema": StructType([
            StructField("Cli",              StringType(),    True),
            StructField("CnpjGbd",          StringType(),    True),
            StructField("CnpjIf",           StringType(),    True),
            StructField("DtRms",            StringType(),    True),
            StructField("JstCta",           StringType(),    True),
            StructField("NrRms",            StringType(),    True),
            StructField("NrUncoCta",        StringType(),    True),
            StructField("Opr",              StringType(),    True),
            StructField("SeqlRms",          StringType(),    True),
            StructField("TipCta",           StringType(),    True),
            StructField("TsAclt",           StringType(),    True),
            StructField("dt_processamento", TimestampType(), True),
            StructField("dt_arquivo",       DateType(),      True),
            StructField("nm_arquivo",       StringType(),    True),
            StructField("tipo_elemento",    StringType(),    True),
            StructField("nr_lote",          IntegerType(),   True)
        ])
    }
    # SCHEMA DA TABELA DE HISTÓRICO DE CONTESTAÇÕES (ACPT113)
    TB_CADPOS_ACPT113_CONTESTACOES_HIST = {
        "name": "tb_cadpos_acpt113_contestacoes_hist",
        "schema": StructType([
            StructField("CnpjGbd",            StringType(),    True),
            StructField("CnpjIf",             StringType(),    True),
            StructField("NrRms",              StringType(),    True),
            StructField("SeqlRms",            StringType(),    True),
            StructField("DtRms",              StringType(),    True),
            StructField("NrUncoCta",          StringType(),    True),
            StructField("TipCta",             StringType(),    True),
            StructField("TsAclt",             StringType(),    True),
            StructField("JstCta",             StringType(),    True),
            StructField("Cli_TipCli",         StringType(),    True),
            StructField("Cli_IdfcCli",        StringType(),    True),
            StructField("Opr_NrCtrt",         StringType(),    True),
            StructField("Opr_NrFat",          StringType(),    True),
            StructField("dt_processamento",   TimestampType(), True),
            StructField("dt_arquivo",         DateType(),      True),
            StructField("nm_arquivo",         StringType(),    True),
            StructField("arquivo_processado", StringType(),    True),
            StructField("tipo_elemento",      StringType(),    True),
            StructField("dt_hr_carga",        TimestampType(), True)
        ])
    }

    # SCHEMA DA TABELA DE HISTÓRICO DE CONTROLE DE CONTESTAÇÕES (ACPT113)
    TB_CADPOS_ACPT113_CONTESTACOES_CONTROLE_HIST = {
        "name": "tb_cadpos_acpt113_contestacoes_controle_hist",
        "schema": StructType([
            StructField("NrUncoCta",    StringType(),    True),
            StructField("CnpjGbd",      StringType(),    True),
            StructField("TsAclt",       StringType(),    True),
            StructField("Cli_IdfcCli",  StringType(),    True),
            StructField("Cli_TipCli",   StringType(),    True),
            StructField("TipCta",       StringType(),    True),
            StructField("JstCta",       StringType(),    True),
            StructField("Opr_NrCtrt",   StringType(),    True),
            StructField("Opr_NrFat",    StringType(),    True),
            StructField("ObsCta",       StringType(),    True),
            StructField("CdOcrCta",     IntegerType(),   True),
            StructField("DT_REC_CTA",   DateType(),      True),
            StructField("DT_STATUS",    DateType(),      True),
            StructField("DT_RESOLUCAO", DateType(),      True),
            StructField("ID_FLUXO",     IntegerType(),   True),
            StructField("DT_HR_CARGA",  TimestampType(), True)
        ])
    }

    # SCHEMA DA TABELA DE CONTROLE DE CONTESTAÇÕES (STATUS ATUAL)
    TB_CADPOS_ACPT113_CONTESTACOES_CONTROLE = {
        "name": "tb_cadpos_acpt113_contestacoes_controle",
        "schema": StructType([
            StructField("NrUncoCta",    StringType(),    True),
            StructField("CnpjGbd",      StringType(),    True),
            StructField("TsAclt",       StringType(),    True),
            StructField("Cli_IdfcCli",  StringType(),    True),
            StructField("Cli_TipCli",   StringType(),    True),
            StructField("TipCta",       StringType(),    True),
            StructField("JstCta",       StringType(),    True),
            StructField("Opr_NrCtrt",   StringType(),    True),
            StructField("Opr_NrFat",    StringType(),    True),
            StructField("ObsCta",       StringType(),    True),
            StructField("CdOcrCta",     IntegerType(),   True),
            StructField("DT_REC_CTA",   DateType(),      True),
            StructField("DT_STATUS",    DateType(),      True),
            StructField("DT_RESOLUCAO", DateType(),      True),
            StructField("ID_FLUXO",     IntegerType(),   True),
            StructField("DtRms",        StringType(),    True), # ADICIONADO EM 30/01/2026 PARA ATENDER REQUISITO DO ACPT115
            StructField("NrRms",        StringType(),    True), # ADICIONADO EM 30/01/2026 PARA ATENDER REQUISITO DO ACPT115
            StructField("DT_HR_CARGA",  TimestampType(), True)            
        ])
    }



# COMMAND ----------

class CadPosTableManager:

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
            logger.info(f"✅ Tabela criada: {full_path}")
        
        return spark.table(full_path)
    
    @staticmethod
    def insert_data(df, table_config, mode="append"):
        """
        Grava os dados utilizando a configuração da tabela.
        Aceita 'append' (padrão) ou 'overwrite'.
        """
        # Monta o nome completo automaticamente
        full_path = f"{LoaderConstants.DEFAULT_CATALOG}.{XMLGeneratorUtility.Parameters.Schemas.SCHEMA.value}.{table_config['name']}"
        
        logger.info(f"Gravando dados na tabela: {full_path} | Modo: {mode}")
        
        df.write.format("delta").mode(mode).option("overwriteSchema", "true" if mode == "overwrite" else "false").saveAsTable(full_path)
        
        logger.info(f"Gravação concluída com sucesso em modo {mode}.")


# COMMAND ----------


#     import tempfile, shutil
#     import gnupg
#     import re

#     def _fmt_fp(fp: Optional[str]) -> str:
#         if not fp:
#             return "—"
#         fp = fp.replace(" ", "").upper()
#         return " ".join(fp[i:i+4] for i in range(0, len(fp), 4))

#     def validate_and_clean_pgp_key_v2(key_data: str, key_type: str) -> str:
#         """
#         Valida e limpa dados de chave PGP, corrigindo formatação e removendo armor headers
#         como 'Version:' e 'Comment:' entre o BEGIN e o payload base64. Mantém comportamento
#         anterior (headers/footers corretos, reflow para 64 colunas, newline final).
#         """
#         if not key_data:
#             raise ValueError(f"Chave {key_type} está vazia")

#         # Normaliza whitespace e quebras de linha
#         s = key_data.strip()
#         s = re.sub(r'\r\n?|\u000d', '\n', s)  # CRLF/CR -> LF

#         # Determina headers/footers esperados
#         if key_type == "private":
#             header = "-----BEGIN PGP PRIVATE KEY BLOCK-----"
#             footer = "-----END PGP PRIVATE KEY BLOCK-----"
#         else:  # public
#             header = "-----BEGIN PGP PUBLIC KEY BLOCK-----"
#             footer = "-----END PGP PUBLIC KEY BLOCK-----"

#         # Tolera ruído antes/depois: recorta do header ao footer
#         h_idx = s.find(header)
#         if h_idx == -1:
#             raise ValueError(f"Chave {key_type} não tem header correto")
#         f_idx = s.find(footer, h_idx)
#         if f_idx == -1:
#             raise ValueError(f"Chave {key_type} não tem footer correto")

#         body = s[h_idx + len(header):f_idx]

#         # Quebra em linhas para processar armor headers e payload
#         lines = body.split('\n')

#         payload_parts = []
#         checksum = None
#         seen_payload = False

#         # Regex utilitários
#         only_b64_eq_ws = re.compile(r'^[A-Za-z0-9+/=\s]+$')
#         find_b64_run   = re.compile(r'[A-Za-z0-9+/]{16,}')  # heurística p/ início do payload
#         # checksum pode vir em linha própria (=xxxx) OU grudado ao fim da linha do payload com espaço
#         inline_crc_re  = re.compile(r'^(.*?)(?:\s|^)=([A-Za-z0-9+/]{4})\s*$')

#         for raw_line in lines:
#             line = raw_line.strip()
#             if not line:
#                 # pula linhas em branco antes/entre blocos
#                 continue

#             if not seen_payload:
#                 # Remoção de armor headers (Version:, Comment:, Hash:, MessageID:, etc.)
#                 # Porém alguns casos têm base64 após o header na mesma linha.
#                 if ':' in line:
#                     # Tenta detectar se existe um "run" base64 longo na própria linha após o header
#                     # Ex.: "Version: ...  mQENBG..." / "Comment: ...  xsBNBG..."
#                     # Procura a primeira sequência base64 longa na linha (após dois pontos, se houver)
#                     # e inicia o payload a partir daí.
#                     # Considera tudo após o último ':' da linha.
#                     after_colon = line.rsplit(':', 1)[-1]
#                     m = find_b64_run.search(after_colon)
#                     if m:
#                         seen_payload = True
#                         tail = after_colon[m.start():]
#                         # Se houver checksum inline no final, separa
#                         m_crc = inline_crc_re.match(tail.strip())
#                         if m_crc:
#                             tail, crc = m_crc.group(1), m_crc.group(2)
#                             checksum = '=' + crc
#                         # Remove qualquer caractere que não pertença ao alfabeto base64/=
#                         tail = re.sub(r'[^A-Za-z0-9+/=]', '', tail)
#                         if tail:
#                             payload_parts.append(tail)
#                     # Caso contrário, é só um armor header -> ignora
#                     continue

#                 # Linha sem ":" — pode já ser payload (com ou sem espaços)
#                 compact = line.replace(' ', '')
#                 if only_b64_eq_ws.match(line) and find_b64_run.search(compact):
#                     seen_payload = True
#                     # Se houver checksum inline nessa mesma linha, separa
#                     m_crc = inline_crc_re.match(line)
#                     if m_crc:
#                         left, crc = m_crc.group(1), m_crc.group(2)
#                         checksum = '=' + crc
#                         line = left
#                     chunk = re.sub(r'[^A-Za-z0-9+/=]', '', line)
#                     if chunk:
#                         payload_parts.append(chunk)
#                 # Caso não pareça payload ainda, continua procurando
#                 continue

#             # Já iniciamos o payload:
#             # Se esta linha é apenas o checksum (=xxxx), guarda e segue
#             if line.startswith('=') and re.match(r'^=[A-Za-z0-9+/]{4}\s*$', line):
#                 checksum = '=' + line[1:5]
#                 continue

#             # Se o checksum vier colado ao fim da linha do payload, separa
#             m_crc = inline_crc_re.match(line)
#             if m_crc:
#                 left, crc = m_crc.group(1), m_crc.group(2)
#                 checksum = '=' + crc
#                 line = left

#             # Ignora qualquer linha "estranha" com dois-pontos que apareça depois (defensivo)
#             if ':' in line:
#                 continue

#             # Mantém apenas base64/=
#             chunk = re.sub(r'[^A-Za-z0-9+/=]', '', line)
#             if chunk:
#                 payload_parts.append(chunk)

#         # Concatena payload e remove espaços/brancos
#         payload = ''.join(payload_parts)
#         payload = re.sub(r'\s+', '', payload)

#         if not payload:
#             # Mensagem alinhada ao seu fluxo atual
#             raise ValueError("Conteúdo base64 da chave não encontrado")

#         # Reflow em linhas de 64 colunas (padrão PGP)
#         base64_lines = [payload[i:i+64] for i in range(0, len(payload), 64)]

#         # Reconstrói a chave
#         out = header + '\n\n'  # linha em branco após header
#         if base64_lines:
#             out += '\n'.join(base64_lines) + '\n'
#         if checksum:
#             out += checksum + '\n'
#         out += footer + '\n'

#         # Garante newline final
#         if not out.endswith('\n'):
#             out += '\n'

#         return out

#     gpg_home = tempfile.mkdtemp()
    
#     gpg = gnupg.GPG(gnupghome=gpg_home)
#     gpg.encoding = 'utf-8'
#     gpg.options = [
#         '--no-tty', '--batch',
#         '--allow-old-cipher-algos',
#         '--allow-weak-key-signatures',
#         '--ignore-time-conflict'
#     ]

#     secret_name = "CADPOS-TRANSUNION-PUB-KEY-PGP"
#     key_text = dbutils.secrets.get("key-vault-secrets", secret_name)

# #     key_text = """-----BEGIN PGP PUBLIC KEY BLOCK-----

# # xsBNBF90pn4B
# # CADAdzl82t1kok3TQDzgX5Teixi1o8kAq3lD+8zA//O6CzX9P67Q dgNp+ufFMbW
# # fELWLjHisOJmOAdsAZy6UYWcLjtoCryp2hMLSz5ix3WKnqu0YCdge NDFb/8oU1a
# # CaWY4vDA3Y8867WHy3HYqLcsT5dHTWu+kL4PMuHE5VS/Uquw+vZ/te SqN8ZZ3Hi
# # 6Gndrpn52ynow5/bRhw7RRQgIyUbrtAZhDug2dfWSRJQ/+CsX8hun1S MBCXhSyd
# # uwbgjdBIY2EJ1VFeX7l3k109/eZyPMFe2gE1hfkfgPpV5CF5AWC70PyC qKxpwB8
# # VFspT1qjN3XLPZIEyuMKbM87myJyPABEBAAHNLUhDUDExNzI1MTc2IDxI Q1AxMT
# # cyNTE3NkBib2F2aXN0YXNjcGMuY29tLmJyPsLAjQQTAQoANxYhBIQYbLmH GhcDl
# # nCW9jVl2FoCJlmMBQJfdKZ+AhsBBQkLRzUABAsJCgQFFQoJCAMCHgECF4AA CgkQ
# # NWXYWgImWYwlYwf+IQTO/k8Tv1c5HKfOT2rVXDFJ5nSop+OFQjEj/ZXv37lp iTP
# # nYWIvhMSM7p+ETk+5q/hfLeaNjXwwmnJQlaFzTgY/hSOwrYsp+J8wg5sT3lUh nX
# # wEXV1oBnmjoegPfqX1lF1iSzbOIXGgA5NRaEfKpXOvxuNjqyguDMK8gRtc1OTi 4
# # LqhXRoNsQDkki+HQwZTWXw0G5hK46P75sdqVs0QkDqgyB045uSVzFh6yYatJpON
# # QThrV9gchI7wv43UVL2Eo5EiZe8vGCXmLyeRJyqWDNLLXRO1uq2Fxov2rhzNRnlV
# # W8TwTp6NGy88BvhUrqJ1kTbnz24+6gn5M4/i6yuJWM7ATQRjPfdMAQgAmqn1WWs
# # p it7yXzXK47YZUXEipjIOet8q2bmN3E1nKhHVi4i8V00/wuDQcy8u3vYYCcI0QQ
# # eV njrAH0XKKH6uZ5KdyUa2YjTfVfiJcnRfBYVwLWmJzthY23jZPA+tNrf3WXe1U
# # pZv L/cYoBOFYjwqL11tKMcIvl73PGXSKXC1ZS+n4C/cPmyRj1M8vTElUgorFn2+
# # 4+nK POk7UQJX7MqO3WQyWNgjw/WfCpO7WgmU9XsLvqj9+w3AA6AssQlPZtDvg9M
# # hwZpw lGekCiK8qKSqVKv3a4UkDJEWxHBhqeL6bc74yHEoS7DGVY52OU03T07950
# # qOyQCs z1FXsfYjGl7SZwARAQABwsCYBCgBCgBCFiEEhBhsuYcaFwOWcJb2NWXYW
# # gImWYwF AmUeyrgkHQFSb3Rhw6fDo28gZGUgQ2hhdmVzIGVtIEV4cGlyYcOnw6Nv
# # AAoJEDVl 2FoCJlmM+3wH/3gQmhS87ccPGCZE7Td5vWDkuX9hbz3NY1XqAeMDyk3
# # pwOubCo6u 5CM6zHO3P/vvLwwreS0LgCwuYk9YQu/DN/mHPWn3fhzOETej7Ops9F
# # d3Tr/QXSut j38PxecQqAueITOc0P9NwlHQENFM8sHl45bkM1mx7F/Q9vnMOIbOD
# # Sh3wvZZv2e+ etYEM0HZNF4lkSSToHZdI874nmEBOaLls0IkVbvhwJtdXFia06Zw
# # fZ9BCAnHr0eW m7n6C8Vbddq4pAcXgGOor9eV1ldVBeEaaQRzniP7xZYk7DIB7Te
# # kHh9UErSaf2uj dTN3DSVkbUC7BJLAhQ22IP1dADQHpZox78bCwbIEGAEKACYWIQ
# # SEGGy5hxoXA5Zw lvY1ZdhaAiZZjAUCYz33TAIbAgUJAeEzgAFACRA1ZdhaAiZZj
# # MB0IAQZAQoAHRYh BLXwiE9rEVy5Tuoct3EUxJ/CQblPBQJjPfdMAAoJEHEUxJ/C
# # QblPqPMH/ROisQrf 3oVdso1bR29D6xUIv84w+HaP4P9iGcEVlCyK4RQ71TlIGK5
# # PYJzGc7942k+FqI1+ udZteeW7ucJakkeKv1PBWMRgk5DazithAHKE4JE733e/lz
# # +BW7ErAS4Dczfxm1Fm Q2USEakqYA590ovt86UFJmf6UphUp+aFrp1aKTf64oXIu
# # GIiW+fUYjj4l/482DNY +dCAd33mD2pg8PlsqdjLGSl+OaoLfTf8nNTqoRg0D7jT
# # GUDFb4kvLWeRuHuU9e1W ZXnm8W25pYjKmYrXk9U8akwCDeSQrFFwNf/Peme90GX
# # Gc8dXmk+evWyYjFB1B/gi 8VeZFBhR77Cou5u5QQf+LZUSRE0J0edl39FOlKAcJV
# # nHScA8vndCZAPugGVZcj2h cvOP6s7M+9Tt8etQuub8IHLXb4Lxp9GsReL96TqDT
# # ReUlQ5dFYzOHxYKmYjg0gmq aJAIgrwQ7pTyji/1j+wvnMBWIoZRP0WqXNJWhT2m
# # 5DD5+SOWc2lgF0hXD0qmuHyZ /sA5Iw6MV0wEOX+mKhoiXWqQwEos/tsS/sv6sPv
# # J4sgbocdzDZeggUEuSYPmG2qJ iDCUvzh8CANR/QQ/u/3aIMGDc1Ectvr42P/c9a
# # Cp7Uc4tHPsam5k+53Uhx53qiTg Qg6ZMprKOHcwhoGJ9Kol+KAuroOVdYYAoqeom
# # sOh8c7ATQRjPfdqAQgArQF+Qo6F INSUW7bpT3WrC4TbI355OQIswBPFh5P1rMQN
# # +y55u/jb/fwQAsTN92b0z48VcWoD +fCIxybbvsyNZO0rufOwbGTQGex2gks95Qd
# # 2/ACIzO3RCWnJCDiptrw8/z0i0qWm 3P9v+VosUeVvOO6nh+wB8KwMctm22Q1it0
# # 8goRtOVLFt61far0qsPX/3n9dnrt9Q AxiuYrwpU8MPkjj+2RGRTd/eDznzEva2X
# # aP/u3Jy1ncbIPohLyCGvdHfJ0b/AqcO P7QhcYTRhbZBFNPUyWsHNgCBRTuF/G/3
# # 5/GnjMFKbNtyN1eevJSKYYkRtxypOm5O rWVGiuDIMng3pQARAQABwsCYBCgBCgB
# # CFiEEhBhsuYcaFwOWcJb2NWXYWgImWYwF AmUeyr0kHQFSb3Rhw6fDo28gZGUgQ2
# # hhdmVzIGVtIEV4cGlyYcOnw6NvAAoJEDVl 2FoCJlmM54YIAIFNng+9aFlR/UEtB
# # XLDS6aT/LUGbOqXe9Bc8xBcZqydTuxeZgiH fd/zYys0ZgyK7ImW3MBgFEVUDVXo
# # 6R9RYF71lJfYZmFgip/5/9oVdmr5em5lFRHE QKdHUCBUnGQC1+5FzmU+d8r0mU6
# # ybIp6eOTgoGHZQalC1+ZmApF5ePiiDZYurfB9 A3Fd8h74bLEkhT9cq56vF2yRPV
# # UqVI+PjtZr5UrwoMsEIIM4NnvzfJTZG04PGKtI c3tExoVgWls2W72+m2k54uMyF
# # 5Yzq0vw7BzSMDIVDSoeintHwwSxbkyEbi4557pQ m1AkbbyLGsgMFXaygiEvo3Jy
# # DbMEeoCO5VDCwHwEGAEKACYWIQSEGGy5hxoXA5Zw lvY1ZdhaAiZZjAUCYz33agI
# # bDAUJAeEzgAAKCRA1ZdhaAiZZjGV+B/9vdo2gAb/K N5m8MxMeTnWlIuXlvi9INR
# # sl/Bj07pVLrMyC+RVddI5gh6GdOlwOENdPoLZoFkju 7g0b0R0rYExJk06DYBKuW
# # BZYMD43G3+niHEryLjVdjoGiNpOTep4l2Pikz2NryMF p0a55F+0cQ8l3jvqn6Fv
# # X8zp/UmgE+5wLuURaGGyOjt+Y0IHUl+esxoCjKL7/3Lk 3NAEorPhI5MM97hFn56
# # bo0b6Y/DZ+2r7VUPitHpbPbc/BUFoQxAnVA2C6BTmFHUC dU65lGt5YX1/GzwhWH
# # J85rf2IsmJMEWyi8mj6atk6V5hlbECi0EqB/1Meu84XN5w jxisSB/rM85HzsBNB
# # GdhxqIBCACybkC67fj90o+NikTh5j5XjtddFQtghK+JqNHd zz9qZ24RL8C2uVsA
# # x4t8tuky76bEWXfE+p6nR7rXT6T8pRP/ze3SPGBPLhJRXriL e3lPLYHncOyHsMk
# # 4OJETwjGTDZl0A5bBFnZ9vTZmdXTDvucez50vv4V33vOWU4vS vlK8hh3Xj/LBre
# # kNrGdjZqi2/CxUOXvn9L04sZbPob/dNTNJiZRYsX/BQg7VLZvO 2Vvry+031oM5y
# # bHSNPCrtsAWL0cwoCj7ObnP6fl5aNI+pzRgQeOUU0zjKnIfv4fv W3US6f15wnH9
# # oB0sqp70sin22x8kay/yChUEhsJU/FxCTwE9ABEBAAHCwbIEGAEK ACYWIQSEGGy
# # 5hxoXA5ZwlvY1ZdhaAiZZjAUCZ2HGogIbAgUJAeEzgAFACRA1Zdha AiZZjMB0IA
# # QZAQoAHRYhBOReLTYRY1ZynaHTdKdj1Fdfr6eYBQJnYcaiAAoJEKdj 1Fdfr6eYW
# # CwH/RFaCssU+YfyrD8EX+pYeMz4NyI112fXXSGNLphpzuUIjNuq8+R/ jYCm+8+F
# # dRD+774NdmKqCgxeu9BjHUdWr6yJISfxsl4uLljVNIkzMqnpaiSEwMkd rs3hcIv
# # xN5e7dAwblYLgSVVhSUZtjYHeG8Z3zIvkh8V0YhS3oLPB5K00EGuWtYeA gNKNIO
# # vXuBDXvYAEtQ9zxKtBaaX87cWsODskIPEV6SGqkw844dtAROCiKCi6/Mgx wtVlI
# # bYTyjQOEh3J+9vIPOG4XSWkIqvRBzhdWLgGyPyJ8oZVrx0MWRGmKenNO+8L DQUV
# # B+3YwKwaF1/S2bryvW+EWJG04tzVuy2TYwf+NHDW3rYoof1mFndHMeZhQLSj +qb
# # B2+UVHbdTkE1cW3SILjOPsU4IjJIyzz11bdqoOBoVmVRm0w7rtjV8RLvmcIbp Oy
# # yv0iZ9K9YplbLe0KWmEEROcgk2xExycI90J9Bo6wOsxMqzS/zysyomxDb15ZiV j
# # hAweu6gAB/RW/RNpS4b8DScNZclKOD+K+UtWgNTQWvxDtRXeWqEHyUmF4ae3R2t
# # 8eJWhtkZE1pseG0DTUVanYbSqabdsStkzeKxFKUlNqD4nIdruTtUdfGEJsHDfoI9
# # nFUDbcu9z+8Fn7y6MNUQ69TBn/5sLgdaxJduV4ecIVVdrbyzD/Xzw0WnhsKYNs7
# # A TQRlHstUAQgAtQTyxaU/kHdwq2E7oE56Ibz9IvRpx8ulRjzpRpWwe/bspNB6xS
# # gI fj5GMy+PuAj1cUuJmCjNdp9ZNvjdv6PfvCCjzblVivknp2rp8sLUhBWI7TwqV
# # vOP L4hp+DWN1NL68c7/FUgW+9LyyMJPz3VE4rpx0jVEsr9xWq0Ne4Q5gvsqI+tr
# # +7po nWJbaGGD3sGyL6f8T/1G29tK+JOyHAscsUDhAp0yNCPndz9Djtvi6iD/OOI
# # SqwYl QuU50HbUvPvgNSvYk6Z5TWY0XIO9DHx5PKI7oy9TClAoxaijMaOpkv+qNg
# # sTcRDS RFg0KGcnCLft55CBmD68ubwXUZ6UlboMsQARAQABwsCTBCgBCgA9FiEEh
# # BhsuYca FwOWcJb2NWXYWgImWYwFAmdhxFQfHQFSb3Rhw6fDo28gZGUgQ2hhdmVz
# # IEV4cGly YWRhcwAKCRA1ZdhaAiZZjFXOB/0ejE+hmRon7SuOggpMeaJqwanGfqK
# # S/a+l++Ye 1m8HTszSCWNyJoMayhvvyGHRaSrQSSuf/SzbpsRLfC3p512XN4AqfP
# # Px2Z1/t7hP rB0v5FcnWTnE2HLMsKStXCukQzwmKzhV7WvhnFDgAJrvzp0ClV2SH
# # qNiGOBOT5Nn W+lekRthaGGQBXEw2pkprQ9wmE+xmDL4/JZMLHJJaZbnK8rDSlXW
# # TqNsk8PmVzzD SeKziGv1s1N2Y0R6rv+xXrGgRDaxD1YFXJiW2wxNvzdhaR+BvFN
# # XAIBUZIpYvmlf z4mlyGRrksy89kgC10p9Ap3/VOVZpEIY17+XM1YIV7o7pMUrws
# # GyBBgBCgAmFiEE hBhsuYcaFwOWcJb2NWXYWgImWYwFAmUey1QCGwIFCQHhM4ABQ
# # AkQNWXYWgImWYzA dCAEGQEKAB0WIQRmdImvVx2LuQDMXnx62wCqDNQYWAUCZR7L
# # VAAKCRB62wCqDNQY WDs3B/oC0UiRstflBFOQEUAjr/lgtjwLInTnz8joaNDOtEn
# # aeVXNfsSW+pCOwDrs XQfMdt2CaweQgYFzAdU3kMYHwALQzrVHOGIzgSVnrQoj/F
# # Xxk7JD7GemMp2PYkBI cLqUNJP0J+wVNsgHrmlgV94jcBUU5exEIqvF02geO5Mx0
# # Mixm3rA+2GbvLXdEfY0 zj57vPt4fGtuD/FtA2dOP7ret6ILlwaZaLBCwt9kuGfs
# # OOaKwCDhFexq5tGU+rqb qzSX5W90sDV9CSN/1PaJrBZQZu3HuzJnbasQ4A/4jp0
# # miyZPZ536gtOfs+WO7on7 ytAdB6+O4gGBmogg4Ky0xZ6f3qUODUMH/j8SZv47IG
# # Uy8uqelQ0vdGdgWXrKmDuK 094eqGJ3sS17Jl++/Ht6wlliM28J1hZop5jbCEMym
# # qKmmLlkW7PNf662uYz/xmYU hpzHiodsyS5tw5Ayym0771zeQSo4DEz+zBhIwTS9
# # CwCk4iFFYr6HKmPmaYTomygS 9hOxM2+3E+b1jz39ZpNihR+WkFbFjA+2Z8cI36a
# # kjNYu0gP5IdxPJF4l4yy/riYF gXPxZVWMqIxV5mJP1x8Fr8Qm6TvmLz/+ymp7po
# # G3E2W2RqPbp+Z0gY50cXsOUCzJ Cc2X3rqAvbcthTJvGtmtOy88Zs6VO5tw2uqM4
# # P/oLUb25b0CWDBfLKTOwE0EYVS0 6AEIALhXWvr/D1Tw0liVP925y0sHSJwatAd3
# # 8CappUAoAizkF5RFV5QO/aCAhTea WCMU1qn8JTp2PCp+/gmfs0JNEyEe4ccAWzO
# # 4qNvStR7Mb/T6T0deHVofeFJpiSLV Vew8gKD1LIG6FUUqBDuUYvsaHT8Oxp3UEm
# # 17OiJsEXJivQn49CH9KggWCVrYXDB7 OJlslND36fgYFBVbbhu4D862IAaaRrEK1
# # PR48uBzk364EAlC3I243nvFOp+Q5qGO rhE4aLAUpEQV5pS0D7475xjl1PFZVrJd
# # o/TzA5mGV4EY46RZEI8ZrnzhkzllvpoU GxV5ybTtKnfwlCysD44MX+YZ/HUAEQE
# # AAcLAhwQoAQoAMRYhBIQYbLmHGhcDlnCW 9jVl2FoCJlmMBQJjPfosEx0BU3Via2
# # V5cyBFeHBpcmFkYXMACgkQNWXYWgImWYym LAgAgYwTNtpsRoLOO5jodW8SghzOD
# # ZAQUVkk8MBD4uKbD4ekc74S5f1IdbNVQFbu 79diWiBvm5afGjHttbsUXMj1voP9
# # iF0vBlD9Gubbo9mUcQpA+y6EOlD2Q143InJX ONC2BwRRey8BWGY/9gvVxLAQhrl
# # kfn6vKBO2wFxPqch//XLFH26I7Q+Mg1jpZklt /6Fo/IASQc6rpJRmJyq1WBu4xA
# # cfxpDjs3OgbiIa40Mjxqx3Juz1FyxfaCajgELV YQ+obpFhLw2zzuDRBl2K/nvnc
# # pR979bJzuPsGW/KEqZtPqd3YOvKjhZTVdAGfF/n PyHiRX5nK2siKkVIopyh0PLw
# # ocLAfAQYAQoAJhYhBIQYbLmHGhcDlnCW9jVl2FoC JlmMBQJhVLToAhsMBQkB4TO
# # AAAoJEDVl2FoCJlmM/JIIAIwqtZTid/2ubTXKohXx lbOmLvM1ldnwv9KkRmTGy1
# # +I3j46wBOcbqBB3Z5+dmMhQiB+kmcYtWj1Meakx7Lb aQw49JeF4T5eZg9b91/IV
# # CZu6ih8Gb7tgm8zn+JxNSgKTGtLEZhlysBRb0LgWqGV GGuhg6fvm8FCgxTe/nII
# # QHbZ0q3laFnKlDCt7ocSgkJJkGoG9/jPXi82vrXiMOAR e+GsO1sY1103RkET0G0
# # zoBTjPaaF3C9uUlEDHMh6tgt4rg8w1/JX5Y+IYVKevi3m eiBWQdlUC+ITl/FPJ3
# # rx1XzM2pbAFx/HTTun691+wpxC+JN8RuawfiJysDxYt0WG ofPOwE0EZR7LagEIA
# # MK2U4GT0Q7AnWZuEjBMuTGkgvmZM7Aw9210dBfP+H7PKa32 5xCC3WXWT4+aVz+Z
# # lMKKCP6VlmMyOROduPMllsXFELo7cZ2t5uBfpxo18/FOoqbe wfCPU1FLmq7CNxo
# # NFGrVO3WwLWUOZLJb2CC7H/9DQ16EFZpir2ymZIOWMArRmJUm XjbzO518L3orLQ
# # dlKSAfSyKrVNr99Rb/la5N0M/YTV0Raw+8K3WmDQ7waHsfdyme iYcuW9t+ZB4az
# # 4CDLH2akPqEyE8GrK6rCkrCn4XFiARZymXICGzNTUQyd/IPXvlA cnLOB+ZLuhd/
# # YujZqU/4LdlnxQgtPiCzuvCzQOcAEQEAAcLAkwQoAQoAPRYhBIQY bLmHGhcDlnC
# # W9jVl2FoCJlmMBQJnYcRrHx0BUm90YcOnw6NvIGRlIENoYXZlcyBF eHBpcmFkYX
# # MACgkQNWXYWgImWYyxRgf/eJto2VwVPh6nohHRmF61PTbpIZx8PU3F 0RTkzvaAS
# # I54x+RPSauIDaeQ+u35SRGG7rWZfSq8BOnkA6x0Dqp+/pVnKibCoTW1 Qjsv5itS
# # Homgi80phJ8s7Kg5dQa1Xd5US1zf7TiAuQxmFAlLXqsapy+pd7Buue4F gZGTx6q
# # 4YRJWNedEpyb+iIH21c38ZTFsQeGLo6AHpLkLe675JZ5i/HkuLUDT5R5S 2hicKF
# # XQW+fB4wBV9gEP6pQfuQIXBvdtoJ8EonHZpyZJevyji936oSGmPMnsw+sE dHAf3
# # 1SOeglMVVfEA8O+nImb1crPiXGYNM2gnh+W1GNr+HJ0qUuFA8LAfAQYAQoA JhYh
# # BIQYbLmHGhcDlnCW9jVl2FoCJlmMBQJlHstqAhsMBQkB4TOAAAoJEDVl2FoC Jlm
# # MhdMH/1hTRTzmeyGSNG9F9+ak78K8qnGS2Y/NG11bsLETtkO4ssKqP+UABnHY os
# # qG/jgm8zQGdtz9O7dw4hyzZcSA5GTb9EpuOyIrVT7UuCrUMj4RLlzjAtA9kbsP T
# # pIcVyhkLGz7FqnFYTBLwpeI6qQc7rxbqmBz39sFwe9CbxViHyf7UsGQTbYmwgcs
# # U/blVHzjvLfWdTFkVRlCSmTzUmrsGgsHCPLkyVZZ9mB7sKq3ARpx8fihUTRFM7qx
# # oSrekJJGxKn7SLmSfscrt74v/HoiOimNI9TLQzhOGB3iiBFBJZibJ3D65YyBC3Y
# # V LdRwtIwufjPjvGdLSHTd2z1w6FhcPKzOwE0EYVS0ogEIAMgeB1RcBte63Y/wWK
# # e+ BGTHdBfiA7HUL1fF8zn4TT4btnnqU3jOrrku5HyBwBh1gILeGfkzeo/a6+nno
# # bbA prse+1jw9eA6ChHo0FqddEFqMwac/i/XBsPdtcUguQFpLmYYXSiOJpKsD7yr
# # Qz5A ECAM7mzP/4S8mB8oPKDgkzKhg1sV4T8yJtH+ZAV016PN8lSphdl1u3V+340
# # VTQH+ dnF1CSq2Mu1HkEbfXq/wks9OIoHMXEDfHodDSmYOtmamAwLAfWHojC+Qsg
# # xtYOJa NnYnfn6AVvPgI9/3b/8LH0FPJl35WgI5jlozB9HSc+1fTuOuJe857WyCZ
# # HOUWfOO gb0AEQEAAcLAhwQoAQoAMRYhBIQYbLmHGhcDlnCW9jVl2FoCJlmMBQJj
# # PforEx0B U3Via2V5cyBFeHBpcmFkYXMACgkQNWXYWgImWYw68QgArEku3o9hxnX
# # UCJRPr+K1 3nrvujFHFeHtYUc+mk1lhqGCi2hNki21hQwv7ts+obNh8c+yRK76SB
# # TgvSGFzDw4 rV+Bnl0q+aQo7yenVyw82jk/cTWrgWSxTMbzN4RkjNlZi8aeaRrSu
# # QpJrNehlFmS xpvGv4wdChphwXhqbNHFhbUcEPkPDFzypTiYvl4C9YRXx2GlO2J/
# # qvpmNro/IkOx 9+oiTkZZp444jkE2gbDXH3p2S02YC4/gU79y4N6wEAXJ80Sz0dB
# # 9ATg7lZpDNW66 QNNC/mm+2tYo/cNindc0F0nLm1TqmwoNADaR8h3Y8k9JBjhYfY
# # Z2qhrqOFoGJ9fN LcLBsgQYAQoAJhYhBIQYbLmHGhcDlnCW9jVl2FoCJlmMBQJhV
# # LSiAhsCBQkB4TOA AUAJEDVl2FoCJlmMwHQgBBkBCgAdFiEEkNKXwsFuT0rrdJ7g
# # pzroCzE/SLYFAmFU tKIACgkQpzroCzE/SLabaQf/a06UbbKnmXajnS21qhOA5in
# # pU1nR0BA4egULYO/t pGroayerLkEPMDzfCzCoIvDLZbHhbO/CY+BKz6zpx3gTrv
# # TZR94uXsFuYZm5gqFk MeWNLd/OFMa0rDfr+de45BmziMZC1ZddRJ+g42z+/Zfhl
# # 8uIHLXzrhlqbBVGUdRy EjF/0hh1HgmZBf53z2hndvHkzHeUtizWz1FkOHBUz7cX
# # 0yUSAUyoQKeSIEEBEfUp sWfbsd88k9PtSdLd+ZplgtdWChokZIO2W8DgxIW+kTJ
# # /o/w+Y/4cH5+1+QfKnkHc 6KUsMUHXJePE9gmeEBUTYLaFrfLHrmCGoq/bqhzmHp
# # WA20mbB/9D2UtP8BPnTUCm 2yfgsTTZM/y8FiLeQk1XyndJd8FskJhMzoh2DCFFL
# # jPLVuIW0Ml5i0AGadzKru9B DqohPIaH1qVM02AQfhwxTSLAvwlvP3c6XuCF7zF5
# # 39J8VFdMLFiaZc/ZqziSOnAc WHQDpkoTeznTRl7fVdANDYNPYlhoxZvYpNMOL1C
# # qhwM2sMHoPd5nUOP5VZLy63Qh HGH5cgUM0M0DIcOr+KRq+KOmtDD67JuxSuol4k
# # cdu5j/1alvWUTOA2iMu4Hmix2y Q6mVVXJ30jXwAmf3avZsjmuDDFLgS8dAGVQls
# # F5NIRzqHelFwBo5J9JhhSTXJz2Z cis41kzazsBNBF90puMBCADPyBLFc0P2UqXV
# # Qajy78NEtgzX8H/1hJ9Xat2oddyy 8uYDYYtWERZzxjZdOHCivbMwprNJnmrMboX
# # PvsERUCBUYw7KGEHimsBcAVmlRPQv 7aKGakq1TuCZ79BJ2aRVmTUwmpHzMc+FN7
# # ocva2ikUDnOdSc/77hCZ2uA4XpnyaJ gnZtoANZOlwhyBHSHDpM3oe5rJuziVO2b
# # JpUs5CjED3JJql6iirdnTHGEvJFwYbE XIYv/txFYDJNslPKIL2Ego5ICPnPyx92
# # THLRwyFrwAtBMz5NyuG6jEGnTukTB6sO azLMctKTmFyjEewJlBhBmctqJMUg1sJ
# # av+pIIXVH3k7nABEBAAHCwJgEKAEKAEIW IQSEGGy5hxoXA5ZwlvY1ZdhaAiZZjA
# # UCYz328yQdAVZhbW9zIGdlcmFzIGFzIG5v dmFzIHN1YmtleXMgRSBlIFMACgkQN
# # WXYWgImWYzm1QgAobPkrWyRg16XKIVQZ5Lq WNKyh6vE3TOdAmBxCjFY01hrq4Z3
# # ecv6SIxXWG7K8T/3aoZhW/zTlM9UNaBXTGIU 0Ud+VzW3aAEOCbgZlST061S9Kwq
# # jMhNfNhr0WtEH0ZARDCS5EKxCNW1G5EKmwxfH tdp0IrBBIww3LceDX1fSSWPrcN
# # D3dg+vQ1b9OofXfO1ExpNj/RsfnFkGXypsetKb qeyA+MKcDG2ZKPcGGfMrGIEsN
# # BFkqwIjLpFIXDzvRq9utKUW+736KaGzfBGp8ox4 YCSQxF3LKYclJGLmUDcmzXul
# # 14M3FpZtfAj2HdZ0YBelK8E7nA9yEM/SceaoTxQ/ mcLAmAQoAQoAQhYhBIQYbLm
# # HGhcDlnCW9jVl2FoCJlmMBQJhVLNmJB0BUm90YcOn w6NvIGRlIENoYXZlcyBlbS
# # BFeHBpcmHDp8OjbwAKCRA1ZdhaAiZZjO8kCACc0INk Sd/Ue67kHtUnsIWKfyt3W
# # mTYkZVdTRQ/hGWMIrmgyVQcrLpx8UD+/k5D8tiVPYm+ zudCuRhpUewEb86pm8Q0
# # WhDg/14MJmxloGkYu28V3V4yG9NPWe2WMfabKgxgKg2w xLIWRpB6ZjXjzVIi4ra
# # P2IeB1p4CWb3CC1hBu4lLa0uCUukLYXi/SlVfVS74HdVt yTbrzC+2HM2/oLz8bu
# # nbskoe80/kPq+7zTLSIAncU7GT9D+wXYGvoDfrCEG0Hccn kJhcHQUjiygjA2+cE
# # YzwnJ/eK0v+H4G3EhtuZN63lWLJ6OwsODqohqDSpMuSKYnw CRPg2Cmh8uasHb15
# # wsGyBBgBCgAmFiEEhBhsuYcaFwOWcJb2NWXYWgImWYwFAl90 puMCGwIFCQHhM4A
# # BQAkQNWXYWgImWYzAdCAEGQEKAB0WIQQh6NYFPfjUbYbweoM8 tzh4sMmMrgUCX3
# # Sm4wAKCRA8tzh4sMmMrpd4B/9n5RDx9hB7Ti+IUOMkXuF/3LKF 7iioCcTHMuO7g
# # AzpzQkRN4cIGha19A2T8urWx6lAHY4S8ZixtfC0XUxxgUePvmxD a45s6HGPCrIN
# # esV4tTWaKNoJCKFN1xjgo26fpJuPnWXYZtUqjto9rGXtimfJC8dH gDLJNcx8iJx
# # JzBeSPkQHfQT7noCXV2bkmSqdpyhyzoAaGuVPZKFLhchfr3o3WMsB VJJzVw/8BI
# # n4MaTZcBGvcSiyuu1IahsKGAIUEEfCTpXWdebxDGn07dYldyQ4uNy4 Ye8cAFgKc
# # 9WbPgqXeE0jBRsXhabivASkf0g/kgEOoUCenKF9q8Iun2TOE5zMXE0H /jzVOVUJ
# # Ypa/oa5UKwla7jG5Br/CJLEhH3/GhzPDDC92RPA/h/JIeFSkqCNPuRa9 40KNFXp
# # A3RP8Xq1ibgcTPKOwNzPDxr0hVathOgcqU08kmhOXBgz9SMoFNsnaoKwo QeaB1q
# # z3PkjygiKqVZ5uwz5oi40yYe35UwFV5o9Pc/9g9j08kn3RGb1suJbnKCh4 BuBpi
# # gyghqW32sztGtj2u4PAsEV9OimgH/98j0kWpaMjTheZs5KAyIf/YS10vdLS 6Mvt
# # 6rt7sIyHZUXWMUtjk5Tx/c3tbCacvi4h/ZvIrB9ZUHw5IwP7deWvL2yz96oW anC
# # il22SWKy8W5GuTt0ms8XOwE0EX3Sm1QEIANWQAew9DczsI0NjjUSaXDlWisjq Zf
# # he5JCiksn4wrteJF9dVnF6QcJ9enZMCI+aOHwhrnzU4vy1vxFl2WWtdhaUZuYo p
# # 6vC2X6QPRDH9RQ5gASrQQQInsZaFxuwjiHrB21hpaAzDIMa4+6Vrd1ppY3BNvVD
# # FDt/T70glz7t/ntaDt5BgTKrYgBR4wFkiOHry90G4hvpbpG2des7ctImLxzfeAly
# # 59Dmlwtl09AEtkdpfuWX3aywXR0c2h3RAR8amDVbLle4bfpKjPZ2TkI+yrHk144
# # r 9jZapQstMM5lBLhbXz/gnl1qutLcr+jzWF0hnd1J3iPp/D0X8OeboVRaKPMAEQ
# # EA AcLAmAQoAQoAQhYhBIQYbLmHGhcDlnCW9jVl2FoCJlmMBQJjPfbxJB0BVmFtb
# # 3Mg Z2VyYXMgYXMgbm92YXMgc3Via2V5cyBFIGUgUwAKCRA1ZdhaAiZZjAyYB/wI
# # Z9fy CHVweZkwEoBxrWV314ZCPKQ2k0kOyJ2C5r9ZeRxccINwZU42YA+pIwsXW6D
# # IkFo8 IP9Ex4yVdMNBzZMkgqP3u83uMiV+6YN5pfP21nCK0MSPF+l3YId9Z75YwS
# # hdGyM3 kNqDmaEJEfIu78DGeS7gR43DLgdRESyF4CnzVu38HGL08xgRfag83bsiN
# # tobHOOj aT19Ql3vHlegStIBuHfNTeY3A1cm+31c11d4CVlE0bvSqVtEiqOT8j7Q
# # gIyRPec1 9aZs8y0BsETfxEoXT3zMSLh/mbyjk0tksCwUS8v01YPujDlSBHYjj94
# # Y7wtxIorL gg74JAnqHsarZyvVwsCYBCgBCgBCFiEEhBhsuYcaFwOWcJb2NWXYWg
# # ImWYwFAmFU s2YkHQFSb3Rhw6fDo28gZGUgQ2hhdmVzIGVtIEV4cGlyYcOnw6NvA
# # AoJEDVl2FoC JlmMNAcIAKB5hIP475s6M/xBfKnS2Z1M0ZWFqAmxNJj0Kr8PF14C
# # eUj/EQ8C676l 2uEYdQBgL7hyEEABbSkcDU3lpR8v+5cFfR83dSQMQs+W9yAVfDi
# # 6KUVStPDE1Gxs YVF6lcr6dmZqb1ckL1Zrgh2F3318+hOXx+HAmmU0waF8U54TqZ
# # iga7nMzW8jUFzh 5lr/FIual025ek/j2tMfz65GsO3WfoCyd1h4pNmTniGYzNdEE
# # mGoKi2ePcdLbMw0 w1gF6tylGT4Z6A/1wXvNTHRfxWZI8wmn8x68MDZBkDUx3C0+
# # 8Q7TRxBVSWn2+x9t 022av+7tXFa5/P4U0f54GwUMNVOmtkzCwHwEGAEKACYWIQS
# # EGGy5hxoXA5ZwlvY1 ZdhaAiZZjAUCX3Sm1QIbDAUJAeEzgAAKCRA1ZdhaAiZZjG
# # MIB/9Wjfp8HSwwW/2b VV3bXR564yPmOuWu7v5eUnChqTDTIhAr4HKgpEMaIuxlR
# # LCp63LAC/m5aLuoScXj lk8VbxlyIWl+I+94SKjCVAMQn30AQD2tl3/ovw0sraf9
# # BlPap81IA/05C6EzeGvq aUN7JceikidgWdeEqFuhXaYw/+9GeAa08Fr7pDHM5xi
# # NAqGSsSI0aqvNmXvwb5N3 hB4paX50Qvbl0TWVS0pXGxMgmG/CwqCH+VhHNn61en
# # lmHUnq/9myj37XK89FkUW1 eOiORODc7auid6pui4GL1E7kXwDpnqvHCa2W++t5k
# # 2jy/+RoAfd13G4YtrjDquXG M8xLVx04zsBNBGdhxsMBCADq9xCX/t9j1BhiYkCF
# # g+EEAiyfDoXKqj5sp0m+f/Gj ZtxiLAAW/S+ty91AiRd/eg1t2p2aRimPDTjauw3
# # cgDcxUNrax0YXB9Ts9K64qw7Z tuC2tYqMj5ol6EepkvyomQ+CF19S7S0aK2IeKo
# # rSh/4e9zPwLPk6x5/e02nV67/2 PXVo6uNqp3zAsOWFlNFGnpATRz/KD6zkYS0kf
# # ibG4cRZbN9simtKsT9bBwWYdgiH 3MQ7LLPrg4sw0NW3bS5eH4D6Nz8K8fRq34WW
# # Smw5Jg9nxCIU+6q8BL+F7uGN1KHx YC4mgpF08rKVEhY0UxbKV8Br8EkO6AKmWJN
# # DSua0ZkfrABEBAAHCwHwEGAEKACYW IQSEGGy5hxoXA5ZwlvY1ZdhaAiZZjAUCZ2
# # HGwwIbDAUJAeEzgAAKCRA1ZdhaAiZZ jLlbB/wIpk1W1y9xLeoA9UpecvOu5NMVx
# # EdPEjyx0m/q50lKJEF0pqJC7xXOgn7P zuW67djQSSUe9pOxg0GDKkzMqygXf6jh
# # RZ8u7ZTvdgrxj6PoNmZUZ2uS8PN3LiUL t5SGpki8ICTjIMBEnAiphyLBiPQOClz
# # iPZsDJaWhOd3IJa24Fi+4EtZx4kVqxwZ0 xbn1N8mXM+9H97uIO4NFeE2IvO4kO9
# # YjAz8DlYvl+Z4f8336WBliE4JTHFj6cIov eHM+eea/7JlXmTyw5AnUjg/UAyhqO
# # 38UvvCfVBwLbYAPeVQFZLZKFEDjCbWTLYY0 Qt6avBrUlLeGD7/9r6foRfW1vern
# # =XGcE
# # -----END PGP PUBLIC KEY BLOCK-----"""

#     key_text_clean = validate_and_clean_pgp_key_v2(key_text, "public")
#     #key_text_clean = validate_and_clean_pgp_key_v2(key_text)

#     print(key_text_clean)

#     result = gpg.import_keys(key_text_clean)
#     ok = bool(result.fingerprints)

#     fp = _fmt_fp(result.fingerprints[0]) if ok else "—"
   
#     if ok:
#         print(f"   Resultado   : ✅ Import OK")
#         print(f"   Fingerprint : {fp}")
#     else:
#         print(f"   Resultado   : ❌ Falha na importação")
#         if getattr(result, 'results', None):
#             txt = result.results[0].get('text') if isinstance(result.results, list) and result.results else None
#             if txt:
#                 print(f"   Detalhe     : {txt}")
    

# COMMAND ----------

# DBTITLE 1,-----------Teste importação chave PGP---------------
#xml_util = XMLGeneratorUtility(spark)
#xml_util.load_config(XMLGeneratorUtility.Parameters.Tables.CONFIG.value)

#crypto = XMLGeneratorUtility.Cryptography(xml_util, XMLGeneratorUtility.Parameters.FilePrefix.FILE_111.value)

#result = crypto.validate_pgp_key_import_simple(gbd_name="SPC BRASIL")
#result = crypto.validate_pgp_key_import_simple(gbd_name="BOA VISTA/EQUIFAX")
#result = crypto.validate_pgp_key_import_simple(gbd_name="QUOD")
#result = crypto.validate_pgp_key_import_repair_v7(gbd_name="SERASA")
#result = crypto.validate_pgp_key_import_repair_v7(gbd_name="TRANSUNION")
#result = crypto.test_pgp_key_import_simple_v2()

#result = crypto.validate_pgp_key_import_repair_v4(gbd_name="BOA VISTA/EQUIFAX", key_name="84186CB9871A1703967096F63565D85A0226598C.asc")
#result = crypto.validate_pgp_key_import_repair_v8(gbd_name="TRANSUNION", key_name="update_MFT_2027.asc")
#result = crypto.validate_pgp_key_import_repair_v8(gbd_name="SERASA", key_name="258CFE3EC8BCFD38D192FBA0927BA9F7BABC754C.asc")
#result = crypto.validate_pgp_key_import_repair_v8(gbd_name="QUOD", key_name="Comgas_Quod_hml_0xAC81A321_public.asc")
#result = crypto.validate_pgp_key_import_repair_v8(gbd_name="QUOD", key_name="6D341F64890A868935633B6C84C21AD0E2F9CA2B.asc")
#result = crypto.validate_pgp_key_import_repair_v8(gbd_name="SPC BRASIL", key_name="PGP_SPC_Comgas_pub.asc")

#print(result)

# COMMAND ----------

# DBTITLE 1,-----------Fonte criptando e assinando---------------
# from pyspark.sql import SparkSession
# from pathlib import Path

# xml_util = XMLGeneratorUtility(spark, XMLGeneratorUtility.Parameters.Tables.CONFIG.value)
# crypto = xml_util.Cryptography(xml_util, XMLGeneratorUtility.Parameters.FilePrefix.FILE_109.value)

# filename = "ACPT109_61856571_03870719_20251022_00001.xml" #transunion
# filename = "ACPT111_61856571_52044916_20250902_00001.xml" #spc
# filename = "ACPT111_62173620_52044916_20250902_00001.xml" #serasa
# /Volumes/nie_dev/shared/vl_cadastro_positivo/pyxmlgenerator/output/ACPT111/transunion/xml/2025-09-01/
# crypto.encrypt_and_sign(filename)

# COMMAND ----------

# DBTITLE 1,-----------GBD decriptografando e verificando-------------
# from pyspark.sql import SparkSession
# from pathlib import Path

# xml_util = XMLGeneratorUtility(spark, XMLGeneratorUtility.Parameters.Tables.CONFIG.value)
# crypto   = xml_util.Cryptography(xml_util, XMLGeneratorUtility.Parameters.FilePrefix.FILE_111.value)

# pgp_filename = "ACPT111_61856571_62173620_20251229_00003"
# #pgp_filename = "ACPT103_29341643_61856571_20250901_00001"
# #pgp_filename = "ACPT103_62173620_61856571_20250829_00001"
# crypto.decrypt_and_verify(pgp_filename)