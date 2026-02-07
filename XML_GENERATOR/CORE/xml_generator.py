# Databricks notebook source
# MAGIC  %run ../UTILITY/xml_generator_config

# COMMAND ----------

# MAGIC %run ../UTILITY/xml_generator_utility

# COMMAND ----------

# Configuração do logger para exibir mensagens de log no console
logger = logging.getLogger(__name__)
logging.basicConfig(
  level=logging.INFO,
  format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
  datefmt="%Y-%m-%d %H:%M:%S"
  )

# COMMAND ----------

# DBTITLE 1,PyXMLGenerator Class
class PyXMLGenerator:
    """
    Classe que implementa a geração e validação de XML utilizando PySpark e Databricks.
    Gera arquivos XML e ZIP a partir de registros presentes no DataFrame.
    """
    # Configuração do logger para registrar as operações e erros    
    def __init__(self, spark: SparkSession):
        """
        Inicializa o framework carregando a configuração a partir de uma tabela e os validadores XSD.
        
        :param config_table: Nome da tabela com a configuração (ex: nie_dev.sdx_eng_dados.cadpos_parametros_configuracao)
        :param spark: Sessão Spark utilizada para processamento
        """
        self.spark = spark
        self.xml_util = XMLGeneratorUtility(spark)
        
        # Carrega a configuração usando o XMLGeneratorUtility
        self.config = self.xml_util.load_config(self.xml_util.Parameters.Tables.CONFIG.value)
        
        # Carrega os validadores XSD
        self.current_structure = None
    
    @staticmethod
    def _is_blank(val) -> bool:
        if val is None:
            return True
        s = str(val).strip()
        return s == "" or s.lower() in {"nan", "nat", "none", "null"}

    def _build_element_from_schema(self,schema_elem,row: dict,parent_tag: str = None,
                                   is_root: bool = False,tags_ignore_if_empty=None,
                                   element_drop_if_any_blank=None,):
        """
        Retorna:
        - lxml.etree.Element quando a tag deve ser gerada
        - None quando a tag deve ser suprimida
        """
        if tags_ignore_if_empty is None:
            tags_ignore_if_empty = []
        if element_drop_if_any_blank is None:
            element_drop_if_any_blank = {}

        elem_name = schema_elem.name

        # 1) Regras de supressão por elemento complexo (evita parciais inválidas)
        #    Se este elemento estiver no mapa e QUALQUER atributo "chave" estiver blank → drop elemento
        if elem_name in element_drop_if_any_blank:
            key_attrs = element_drop_if_any_blank[elem_name]
            for a in key_attrs:
                if self._is_blank(row.get(a)):
                    return None

        # 2) Se a própria "tag" tiver valor direto no row e estiver na lista para suprimir quando vazia
        #    (uso para elementos simples que carregam texto direto via row[tag])
        if elem_name in tags_ignore_if_empty and self._is_blank(row.get(elem_name)):
            return None

        # 3) Cria o elemento
        elem = etree.Element(elem_name)

        # 4) Atributos do elemento (usando _is_blank + lista de supressão)
        for attr_name in schema_elem.attributes:
            # se o atributo está na lista e o valor é blank → não seta
            if attr_name in tags_ignore_if_empty and self._is_blank(row.get(attr_name)):
                continue

            # se não está na lista, ainda assim só seta se não for blank
            if attr_name in row and not self._is_blank(row[attr_name]):
                elem.set(attr_name, str(row[attr_name]))

        # 5) Filhos (se houver)
        if hasattr(schema_elem.type, "content") and schema_elem.type.content:
            for child in schema_elem.type.content.iter_elements():
                # Regras específicas que você já tinha
                if child.name == "PgtoFatSrvCnt" and schema_elem.name != "FatSrvCnt":
                    continue
                if (
                    child.name == "PgtoFatSrvCnt"
                    and schema_elem.name == "FatSrvCnt"
                    and row.get("StFat") == "A"
                    and self._is_blank(row.get("DtPagtoFatSrvCnt"))
                ):
                    continue

                child_elem = self._build_element_from_schema(
                    child,
                    row,
                    parent_tag=elem_name,
                    is_root=False,
                    tags_ignore_if_empty=tags_ignore_if_empty,
                    element_drop_if_any_blank=element_drop_if_any_blank,
                )

                if child_elem is not None:
                    # evita anexar elementos totalmente vazios
                    child_text = getattr(child_elem, "text", None)
                    if len(child_elem.attrib) > 0 or len(child_elem) > 0 or not self._is_blank(child_text):
                        elem.append(child_elem)

        # 6) Se este elemento ficou vazio (sem attrs/filhos/texto) e NÃO é a raiz → suprime
        elem_text = getattr(elem, "text", None)
        if not is_root and len(elem.attrib) == 0 and len(elem) == 0 and self._is_blank(elem_text):
            return None

        return elem

    def _add_attributes_from_record(self, element, record, element_name, 
                                element_attrs_map, tags_ignore_if_empty):
        """
        Adiciona atributos ao elemento XML respeitando:
        1. Pertinência (apenas atributos permitidos para aquele elemento)
        2. tags_ignore_if_empty (suprime atributos vazios se estiverem na lista)
        
        Args:
            element: Elemento XML (lxml.etree.Element)
            record: Dicionário com os dados do registro
            element_name: Nome do elemento (ex: "Cli", "Opr", "FatSrvCnt")
            element_attrs_map: Mapeamento de atributos permitidos por elemento
            tags_ignore_if_empty: Lista de tags que devem ser ignoradas se vazias
        """
        allowed_attrs = element_attrs_map.get(element_name, [])
        
        for attr in allowed_attrs:
            value = record.get(attr)
            # Se está na lista de ignorar E está vazio, pula
            if attr in tags_ignore_if_empty and self._is_blank(value):
                continue
            # Se não está vazio, adiciona
            if not self._is_blank(value):
                element.set(attr, str(value))

    def _should_drop_element(self, record, element_name, element_drop_if_any_blank):
        """
        Verifica se um elemento deve ser removido com base em campos obrigatórios vazios.
        
        Args:
            record: Dicionário com os dados do registro
            element_name: Nome do elemento a verificar
            element_drop_if_any_blank: Dicionário mapeando elementos para lista de campos obrigatórios
            
        Returns:
            bool: True se o elemento deve ser removido, False caso contrário
        """
        if element_name not in element_drop_if_any_blank:
            return False
        
        required_fields = element_drop_if_any_blank[element_name]
        # Se qualquer campo obrigatório estiver vazio, remove o elemento
        return any(self._is_blank(record.get(field)) for field in required_fields)

    def _build_hierarchy_structure(self, records):
        """
        Agrupa registros em estrutura hierárquica: Cliente > Contrato > Fatura > Pagamentos
        
        Args:
            records: Lista de registros a serem agrupados
            
        Returns:
            dict: Estrutura hierárquica {IdfcCli: {NrCtrt: {NrFat: [registros]}}}
        """
        from collections import defaultdict
        
        hierarchy = defaultdict(lambda: defaultdict(lambda: defaultdict(list)))
        
        for record in records:
            idfc_cli = record.get("IdfcCli")
            nr_ctrt = record.get("NrCtrt")
            nr_fat = record.get("NrFat")
            
            if idfc_cli and nr_ctrt and nr_fat:
                hierarchy[idfc_cli][nr_ctrt][nr_fat].append(record)
        
        return hierarchy

    def _create_payment_element(self, pgto_record, fat_record, element_attrs_map, 
                                tags_ignore_if_empty, element_drop_if_any_blank):
        """
        Cria elemento de pagamento com validações específicas.
        
        Args:
            pgto_record: Registro do pagamento
            fat_record: Registro da fatura (para validações)
            element_attrs_map: Mapeamento de atributos
            tags_ignore_if_empty: Lista de tags a ignorar se vazias
            element_drop_if_any_blank: Configuração de remoção de elementos
            
        Returns:
            lxml.etree.Element ou None: Elemento de pagamento ou None se não deve ser criado
        """
        dt_pgto = pgto_record.get("DtPagtoFatSrvCnt")
        vl_pgto = pgto_record.get("VlPgtoFatSrvCnt")
        
        # Regra específica: não adiciona pagamento se StFat=A e DtPagto vazio
        if fat_record.get("StFat") == "A" and self._is_blank(dt_pgto):
            return None
        
        # Verifica se deve remover o elemento por campos obrigatórios vazios
        if self._should_drop_element(pgto_record, "PgtoFatSrvCnt", element_drop_if_any_blank):
            return None
        
        # Só cria o elemento se houver pelo menos um valor não vazio
        if self._is_blank(dt_pgto) and self._is_blank(vl_pgto):
            return None
        
        pgto_elem = etree.Element("PgtoFatSrvCnt")
        self._add_attributes_from_record(pgto_elem, pgto_record, "PgtoFatSrvCnt", 
                                        element_attrs_map, tags_ignore_if_empty)
        return pgto_elem

    def _generate_xml_hierarchical(self, records: list, xml_structure: str, 
                                    tags_ignore_if_empty=None,
                                    element_drop_if_any_blank=None) -> bytes:
        """
        Gera XML com estrutura hierárquica: Cli > Opr > FatSrvCnt > PgtoFatSrvCnt
        Específico para arquivos com agrupamento hierárquico (ex: ACPT111)
        
        Args:
            records: Lista de registros a serem convertidos em XML
            xml_structure: Nome da estrutura XML a ser utilizada
            tags_ignore_if_empty: Lista de tags que devem ser suprimidas se vazias
            element_drop_if_any_blank: Dicionário mapeando elementos para campos obrigatórios.
                                    Se qualquer campo estiver vazio, o elemento é removido.
            
        Returns:
            bytes: XML gerado em formato de bytes
        """
        # Configurações padrão
        if tags_ignore_if_empty is None:
            tags_ignore_if_empty = []
        if element_drop_if_any_blank is None:
            element_drop_if_any_blank = {}

        # Define configurações específicas
        tags_ignore_if_empty = ["DddTelCli", "NrTelCli", "EmaiCli", "CmdoCli", "CmdoOpr", 
                                "CmdoFatSrvCnt", "TipRst", "TipRstFat","DtPagtoFatSrvCnt","VlPgtoFatSrvCnt"]
        
        element_drop_if_any_blank = {
            "TelCli": ["DddTelCli", "NrTelCli"],
            "EndEtnCli": ["EmaiCli"],
            "PgtoFatSrvCnt": ["DtPagtoFatSrvCnt","VlPgtoFatSrvCnt"]
        }

        # Carrega e valida o schema XSD
        structure_config = self.xml_util.get_config(xml_structure)
        xsd_path = structure_config[0]["xsd_path"]
        if not xsd_path:
            raise ValueError(f"XSD para a estrutura '{xml_structure}' não encontrado.")

        schema = xmlschema.XMLSchema(xsd_path)
        root_name = list(schema.elements)[0]
        root_schema_elem = schema.elements[root_name]

        # Mapeamento de atributos permitidos por elemento
        element_attrs_map = {
            "Cli": ["TipCli", "IdfcCli", "NmCli", "NtzRlc", "CmdoCli"],
            "Opr": ["NrCtrt", "DtCtrc", "CdMdld", "CmdoOpr", "TipRst"],
            "FatSrvCnt": ["DtVnctFatSrvCnt", "VlFatSrvCnt", "CmdoFatSrvCnt", 
                        "NrFat", "TipFat", "StFat", "DtAprc", "TipRstFat"],
            "PgtoFatSrvCnt": ["DtPagtoFatSrvCnt", "VlPgtoFatSrvCnt"]
        }

        # Cria o elemento raiz com dados do primeiro registro
        first_record = records[0]
        root_elem = etree.Element(root_schema_elem.name)
        
        # Adiciona atributos da raiz (busca do schema XSD)
        for attr_name in root_schema_elem.attributes:
            value = first_record.get(attr_name)
            if attr_name in tags_ignore_if_empty and self._is_blank(value):
                continue
            if not self._is_blank(value):
                root_elem.set(attr_name, str(value))

        # Agrupa registros hierarquicamente
        hierarchy = self._build_hierarchy_structure(records)

        # Constrói a hierarquia XML
        for idfc_cli, contratos in sorted(hierarchy.items()):
            # Pega o primeiro registro deste cliente
            first_cli_record = next(iter(next(iter(contratos.values())).values()))[0]
            
            # Verifica se deve remover o elemento Cliente
            if self._should_drop_element(first_cli_record, "Cli", element_drop_if_any_blank):
                continue
            
            cli_elem = etree.Element("Cli")
            self._add_attributes_from_record(cli_elem, first_cli_record, "Cli", 
                                            element_attrs_map, tags_ignore_if_empty)

            for nr_ctrt, faturas in sorted(contratos.items()):
                # Pega o primeiro registro deste contrato
                first_opr_record = next(iter(faturas.values()))[0]
                
                # Verifica se deve remover o elemento Operação
                if self._should_drop_element(first_opr_record, "Opr", element_drop_if_any_blank):
                    continue
                
                opr_elem = etree.Element("Opr")
                self._add_attributes_from_record(opr_elem, first_opr_record, "Opr", 
                                                element_attrs_map, tags_ignore_if_empty)

                for nr_fat, fat_records in sorted(faturas.items()):
                    # Usa o primeiro registro da fatura
                    fat_record = fat_records[0]
                    
                    # Verifica se deve remover o elemento Fatura
                    if self._should_drop_element(fat_record, "FatSrvCnt", element_drop_if_any_blank):
                        continue
                    
                    fat_elem = etree.Element("FatSrvCnt")
                    self._add_attributes_from_record(fat_elem, fat_record, "FatSrvCnt", 
                                                    element_attrs_map, tags_ignore_if_empty)

                    # Adiciona pagamentos
                    for pgto_record in fat_records:
                        pgto_elem = self._create_payment_element(
                            pgto_record, fat_record, element_attrs_map, 
                            tags_ignore_if_empty, element_drop_if_any_blank
                        )
                        if pgto_elem is not None:
                            fat_elem.append(pgto_elem)

                    opr_elem.append(fat_elem)
                
                cli_elem.append(opr_elem)
            
            root_elem.append(cli_elem)

        xml_bytes = etree.tostring(root_elem, pretty_print=True, encoding="UTF-8", 
                                xml_declaration=True)
        return xml_bytes

    def _generate_xml(self, records: list, xml_structure: str,tags_ignore_if_empty=None,
                      element_drop_if_any_blank=None) -> bytes:
        """
        tags_ignore_if_empty: nomes de atributos/tags que NÃO devem ser criados quando valor estiver em branco
        element_drop_if_any_blank: dict { "NomeElemento": ["Atributo1", "Atributo2", ...] }.
        Se QUALQUER atributo listado estiver blank, o elemento inteiro é suprimido.
        Ex.: {"TelCli": ["DddTelCli", "NrTelCli"], "EndEtnCli": ["EmaiCli"]}
        """
        if tags_ignore_if_empty is None:
            tags_ignore_if_empty = []
        if element_drop_if_any_blank is None:
            element_drop_if_any_blank = {}

        tags_ignore_if_empty = ["DddTelCli", "NrTelCli", "EmaiCli"]
        element_drop_if_any_blank = {
                                    "TelCli": ["DddTelCli", "NrTelCli"],
                                    "EndEtnCli": ["EmaiCli"],
                                    }

        structure_config = self.xml_util.get_config(xml_structure)
        xsd_path = structure_config[0]["xsd_path"]
        if not xsd_path:
            raise ValueError(f"XSD para a estrutura '{xml_structure}' não encontrado.")

        schema = xmlschema.XMLSchema(xsd_path)
        root_name = list(schema.elements)[0]
        root_schema_elem = schema.elements[root_name]

        # Raiz com o primeiro registro
        first_record = records[0]
        root_elem = self._build_element_from_schema(
            root_schema_elem,
            first_record,
            is_root=True,
            tags_ignore_if_empty=tags_ignore_if_empty,
            element_drop_if_any_blank=element_drop_if_any_blank,
        )
        if root_elem is None:
            root_elem = etree.Element(root_schema_elem.name)

        # Demais registros → adiciona filhos da raiz
        if hasattr(root_schema_elem.type, "content") and root_schema_elem.type.content:
            for record in records[1:]:
                for child in root_schema_elem.type.content.iter_elements():
                    child_elem = self._build_element_from_schema(
                        child,
                        record,
                        is_root=False,
                        tags_ignore_if_empty=tags_ignore_if_empty,
                        element_drop_if_any_blank=element_drop_if_any_blank,
                    )
                    if child_elem is not None:
                        child_text = getattr(child_elem, "text", None)
                        if len(child_elem.attrib) > 0 or len(child_elem) > 0 or not self._is_blank(child_text):
                            root_elem.append(child_elem)

        xml_bytes = etree.tostring(root_elem, pretty_print=True, encoding="UTF-8", xml_declaration=True)

        return xml_bytes

    def _write_xml_file(self, content: bytes, output_dir: str):
        """
        Escreve o conteúdo em um arquivo.
        
        :param content: Bytes do conteúdo
        :param output_dir: Caminho completo do arquivo, incluindo o nome do arquivo
        """
        os.makedirs(os.path.dirname(output_dir), exist_ok=True)  # Cria o diretório se não existir
        with open(output_dir, "wb") as f:
            f.write(content)

    def _get_batch_number(self, xml_structure, log_parameters, xml_util) -> int:
  
        batch_number = xml_util.generate_unique_batch_number(xml_structure,
                                                             log_parameters,
                                                             new_batch_number=True)
        return batch_number

    def _process_successful_bureau(self, config, xml_bytes, filename, crypto, parameters: dict):
        """
        Processa bureau com validação bem-sucedida
        """
        gbd_name = config["gbd_name"]
                
        logger.info(f"⏳ Inicio de escrita do arquivo XML | self._write_xml_file(xml_bytes, str(xml_path))")
        xml_path = self.xml_util.build_dated_path(config["xml_output_long_dir"], filename + ".xml")
        self._write_xml_file(xml_bytes, str(xml_path))
        logger.info(f"✅ Arquivo XML escrito com sucesso em: {self.xml_util.extract_relative_path(str(xml_path))}")
        
        logger.info(f"⏳ Inicio encrypt_and_sign | pgp_path = crypto.encrypt_and_sign(str(xml_path.name))")
        pgp_path = crypto.encrypt_and_sign(str(xml_path.name))
        logger.info(f"🔐 PGP salvo em: {self.xml_util.extract_relative_path(str(pgp_path))}")
        
        # Atualiza parâmetros (dict)
        parameters["evento"] = 4
        parameters["status"] = 6
        parameters["status_processo"] = 1
        parameters["erro"] = 0
        parameters["gbd_name"] = gbd_name
        parameters["filename"] = filename
        parameters["xml_path"] = str(xml_path)
        parameters["pgp_path"] = str(pgp_path)

    def _handle_bureau_error(self, config, filename, message, unique_batch_number, xml_bytes, parameters: dict):
        """
        Trata erros específicos de um bureau
        """
        gbd_name = config["gbd_name"]
        error_dir = config["error_dir"]
        
        # Gera arquivo de erro JSON
        error_info = self.xml_util.generate_error_info(filename, message, unique_batch_number)
        error_json = json.dumps(error_info, indent=4).encode("utf-8")
        error_json_path = self.xml_util.build_dated_path(error_dir, filename + ".json")
        
        # Salva XML inválido e erro JSON
        xml_path = self.xml_util.build_dated_path(config["xml_output_long_dir"], filename + ".xml")
        self._write_xml_file(error_json, error_json_path)
        self._write_xml_file(xml_bytes, str(xml_path))
        
        logger.info(f"⚠️ Arquivo inválido para {gbd_name}: {self.xml_util.extract_relative_path(str(xml_path))}")
        logger.info(f"📄 Erro JSON: {self.xml_util.extract_relative_path(str(error_json_path))}")
        
        # Atualiza parâmetros (agora é dict, não lista)
        parameters["evento"] = 4
        parameters["status"] = 4
        parameters["status_processo"] = 0
        parameters["erro"] = 3
        parameters["gbd_name"] = gbd_name
        parameters["filename"] = filename
        parameters["xml_path"] = str(xml_path)
        parameters["error_json_path"] = str(error_json_path)
        parameters["mensagem_validacao"] = message or "Falha de validação"

    def xml_generator_process(self, sdf, xml_structure: str, unique_batch_number: str, seqrms: str, cnpj_filter: Optional[Union[int, Enum]] = None):
        """
        Versão universal usando in-place para TODOS os tipos de arquivo.
        Suporta geração hierárquica para arquivos específicos. corrigido
        
        Args:
            sdf: Spark DataFrame com os dados
            xml_structure: Código da estrutura (ex: 'ACPT109')
            unique_batch_number: Número único do batch
            seqrms: Sequência RMS
            cnpj_filter: (Opcional) Filtro por CNPJ do bureau destino.
                        Pode ser:
                        - XMLGeneratorUtility.Parameters.CNPJ enum
                        - int (valor do enum)
                        Se None, gera para todos os GBDs da structure.
        
        Returns:
            bool: True se validação bem sucedida, False caso contrário
        
        Raises:
            ValueError: Se cnpj_filter for fornecido mas não encontrar configuração
        
        Examples:
            # Processa todos os GBDs
            >>> result = self.xml_generator_process(sdf, "ACPT109", "BATCH001", "001")
            
            # Processa apenas BOA VISTA
            >>> result = self.xml_generator_process(sdf, "ACPT109", "BATCH001", "001", 
            ...     XMLGeneratorUtility.Parameters.CNPJ.CNPJ_11725176000127)
            
            # Processa apenas SERASA (usando int)
            >>> result = self.xml_generator_process(sdf, "ACPT109", "BATCH001", "001", 4)
        """
        # Referência ao Enum CNPJ interno
        CNPJ_Enum = XMLGeneratorUtility.Parameters.CNPJ
        
        # Configurações
        crypto = self.xml_util.Cryptography(self.xml_util, xml_structure)
        
        # Passa o filtro para get_config - retorna só o GBD filtrado ou todos
        file_config = self.xml_util.get_config(xml_structure, cnpj_filter)
        
        # Validação: se filtrou por CNPJ e não encontrou config
        if cnpj_filter is not None and not file_config:
            # Monta mensagem de erro mais informativa
            if isinstance(cnpj_filter, CNPJ_Enum):
                filter_info = f"{cnpj_filter.name} ({cnpj_filter.get_gbd_name()})"
            else:
                filter_info = str(cnpj_filter)
            raise ValueError(
                f"Nenhuma configuração encontrada para structure '{xml_structure}' "
                f"com o CNPJ filtrado: {filter_info}"
            )
        
        # Conversão base
        logger.info(f"⏳ Convertendo Spark DataFrame com ({sdf.count():,} registros para Dataframe Pandas)")
        pdf = sdf.toPandas()
        logger.info(f"✅ Dataframe Pandas convertido com sucesso)")
        pdf['NrRms'] = unique_batch_number
        pdf['SeqlRms'] = seqrms
        
        # Adiciona colunas que serão modificadas a cada iteração
        pdf['CnpjGbd'] = None
        pdf['CnpjIf'] = None
        logger.info(f"✅ DataFrame Pandas preparado: {len(pdf):,} registros")
        
        # Identifica se deve usar estrutura hierárquica
        hierarchical_structures = ["ACPT111"]  # Adicione aqui os códigos que precisam de hierarquia
        use_hierarchical = any(hs in xml_structure for hs in hierarchical_structures)
        
        if use_hierarchical:
            logger.info(f"📊 Estrutura hierárquica detectada para {xml_structure}")
        
        # Log informativo sobre o filtro
        if cnpj_filter is not None:
            if isinstance(cnpj_filter, CNPJ_Enum):
                logger.info(f"🎯 Filtro ativo: processando apenas {cnpj_filter.get_gbd_name()} ({cnpj_filter.get_cnpj_str()})")
            else:
                logger.info(f"🎯 Filtro ativo: processando apenas CNPJ value={cnpj_filter}")
        else:
            logger.info(f"📋 Processando todos os {len(file_config)} GBDs configurados")
        
        validation_success = True
        log_parameters = []   # lista de dicts
        
        # Loop único para todos os bureaus (ou apenas o filtrado)
        for config in file_config:

            gbd_name, target_cnpj, source_cnpj = config["gbd_name"], config["cnpj"], config["source_cnpj"]
            filename = f"{xml_structure}_{source_cnpj[:8]}_{target_cnpj[:8]}_{datetime.now().strftime('%Y%m%d')}_{seqrms}"
            
            logger.info(f"▶️ Inicio processo GBD: {gbd_name} | Arquivo: {filename} | Sequencia: {seqrms}")
            
            pdf['CnpjGbd'] = target_cnpj
            pdf['CnpjIf'] = source_cnpj
            
            # Gera XML específico para este bureau
            logger.info(f"⏳ Inicio conversão Dataframe Pandas para dict")
            records = pdf.to_dict('records')
            logger.info(f"✅ Conversão Dataframe Pandas para dict com sucesso")
            
            # Escolhe o método de geração apropriado
            if use_hierarchical:
                logger.info(f"⏳ Inicio geração XML hierárquico | self._generate_xml_hierarchical(records, xml_structure)")
                xml_bytes = self._generate_xml_hierarchical(records, xml_structure)
            else:
                logger.info(f"⏳ Inicio geração XML | self._generate_xml(records, xml_structure)")
                xml_bytes = self._generate_xml(records, xml_structure)
            
            logger.info(f"✅ XML gerado com sucesso: {len(xml_bytes) / (1024 * 1024):,.2f} MB")
            
            # Validações
            logger.info(f"⏳ Inicio validação XML contra o XSD | self.xml_util.validate_xml(xml_bytes, xml_structure)")
            is_valid_xsd, message = self.xml_util.validate_xml(xml_bytes, xml_structure)
            is_valid_file = self.xml_util.validate_filename(filename, xml_structure)
            logger.info(f"Validação XSD do arquivo {filename}: {'✅ VÁLIDO' if is_valid_xsd else '❌ INVÁLIDO'}")
            logger.info(f"Validação do nome do arquivo {filename}: {'✅ VÁLIDO' if is_valid_file else '❌ INVÁLIDO'}")

            # Cria o dict de parâmetros desta iteração
            params = {
                "gbd_name": gbd_name,
                "filename": filename,
                "cnpj_gbd": target_cnpj,
                "cnpj_if": source_cnpj,
                "xml_structure": xml_structure,
                "timestamp": datetime.now().isoformat()
            }
            
            #-------------somente para teste------------
            #is_valid_xsd = True
            #-------------somente para teste------------

            if not (is_valid_xsd and is_valid_file):
                validation_success = False
                self._handle_bureau_error(config, filename, message, unique_batch_number, xml_bytes, params)
                log_parameters.append(params) 
                break
            else:
                self._process_successful_bureau(config, xml_bytes, filename, crypto, params)
                log_parameters.append(params) 
                logger.info(f"----✅ {gbd_name} processado com sucesso ----")
        
        self._get_batch_number(xml_structure, log_parameters, self.xml_util)

        return validation_success
    
    def generate_bastao_xml(self, sdf, xml_structure: str, unique_batch_number: str, seqrms: str, cnpj_filter: Optional[Union[int, Enum]] = None):
        """
        Gera um ou mais XMLs bastões, contendo apenas o header da estrutura especificada para cada target_cnpj,
        extraindo a definição do cabeçalho do XSD relacionado à estrutura.

        Args:
            sdf: DataFrame Spark com os dados
            xml_structure: Identificador da estrutura (ex: "ACPT111")
            unique_batch_number: Número do lote (usado no campo NrRms)
            seqrms: Sequência da remessa (usado no campo SeqlRms)
            cnpj_filter: (Opcional) Filtro por CNPJ do bureau destino.
                        Pode ser:
                        - XMLGeneratorUtility.Parameters.CNPJ enum
                        - int (valor do enum)
                        Se None, gera para todos os GBDs da structure.
        
        Returns:
            bool: True se a geração foi bem-sucedida, False caso contrário
        
        Examples:
            # Gera bastão para TODOS os GBDs (comportamento original)
            >>> result = self.generate_bastao_xml(sdf, "ACPT111", "BATCH001", "001")
            
            # Gera bastão apenas para BOA VISTA
            >>> result = self.generate_bastao_xml(sdf, "ACPT111", "BATCH001", "001", 
            ...     XMLGeneratorUtility.Parameters.CNPJ.CNPJ_11725176000127)
            
            # Gera bastão apenas para SERASA (usando int)
            >>> result = self.generate_bastao_xml(sdf, "ACPT111", "BATCH001", "001", 4)
        """
        
        try:
            # Referência ao Enum CNPJ interno
            CNPJ_Enum = XMLGeneratorUtility.Parameters.CNPJ
            
            # Log informativo sobre o filtro
            if cnpj_filter is not None:
                if isinstance(cnpj_filter, CNPJ_Enum):
                    logger.info(f"▶️ Inicio processo de geração de XML bastão para {cnpj_filter.get_gbd_name()} ({cnpj_filter.get_cnpj_str()})")
                else:
                    logger.info(f"▶️ Inicio processo de geração de XML bastão para CNPJ value={cnpj_filter}")
            else:
                logger.info(f"▶️ Inicio processo de geração de XML bastão para todos os GBDs")
            
            # Carregar o arquivo XSD relacionado ao xml_structure
            # Passa o filtro para get_config
            file_config = self.xml_util.get_config(xml_structure, cnpj_filter)
            
            # Validação: se filtrou por CNPJ e não encontrou config
            if cnpj_filter is not None and not file_config:
                if isinstance(cnpj_filter, CNPJ_Enum):
                    filter_info = f"{cnpj_filter.name} ({cnpj_filter.get_gbd_name()})"
                else:
                    filter_info = str(cnpj_filter)
                raise ValueError(
                    f"Nenhuma configuração encontrada para structure '{xml_structure}' "
                    f"com o CNPJ filtrado: {filter_info}"
                )
            
            xsd_file = file_config[0]["xsd_path"]
            tree = ET.parse(xsd_file)
            root = tree.getroot()

            # Identificar namespace
            ns = {'xs': root.tag.split('}')[0].strip('{')}

            # Extrair os atributos do complexType
            header = []
            ct = root.find("xs:complexType", ns)
            if ct is not None:
                for attr in ct.findall("xs:attribute", ns):
                    attr_name = attr.attrib.get("name")
                    if attr_name:
                        header.append(attr_name)

            # Obter dados do DataFrame usando os atributos extraídos
            df_row = sdf.first()
            
            # Converte Row para dicionário
            row_dict = df_row.asDict()
            
            # Filtra apenas os campos do header e trata tipos
            header_dict = {}
            for key in header:
                value = row_dict.get(key)
                
                if isinstance(value, (datetime, date)):
                    header_dict[key] = value.isoformat()
                elif value is None:
                    header_dict[key] = ""
                elif not isinstance(value, (str, int, float)):
                    header_dict[key] = str(value)
                else:
                    header_dict[key] = value
            
            # Cria DataFrame apenas com campos do header
            df_header = self.spark.createDataFrame([header_dict])

            # Gerar o XML com o cabeçalho extraído
            logger.info(f"⏳ Gerando arquivo bastão com {len(header)} campos: {', '.join(header)}")
            
            # Gera o XML bastão - passa o filtro adiante
            validation_success = self.xml_generator_process(
                df_header, 
                xml_structure, 
                unique_batch_number, 
                seqrms,
                cnpj_filter
            )
            
            if validation_success:
                logger.info(f"✅ Arquivo bastão gerado com sucesso")
                return True
            else:
                logger.error(f"❌ Falha na geração do arquivo bastão - validação não passou pelo {xsd_file}")
                return False
                
        except Exception as e:
            logger.error(f"❌ Erro ao gerar arquivo bastão: {str(e)}", exc_info=True)
            return False

# COMMAND ----------

# DBTITLE 1,teste local do xml_generator_process

# from pyspark.sql.functions import col # Selecionar  DF e Renomear Colunas

# df = spark.table("nie_dev.sdx_eng_dados.cadpos_configuracao_fonte")

# df_109 = df.select(
#     col("CD_CNPJ_FONTE").alias("CnpjIf"),
#     col("CD_CNPJ_GESTOR_BD").alias("CnpjGbd"),
#     col("NR_REMESSA").alias("NrRms"),
#     col("NR_SEQUENCIAL_REMESSA").alias("SeqlRms"),
#     date_format(col("DT_REMESSA"), "ddMMyyyy").alias("DtRms"),
#     col("NM_PRINCIPAL").alias("NmPpl"),
#     col("CD_CNPJ_PRINCIPAL").alias("CnpjPpl"),
#     col("DS_SITE_PRINCIPAL").alias("SitePpl"),
#     col("DS_LOGRADOURO_PRINCIPAL").alias("LgrEndPpl"),
#     col("DS_COMPLEMENTO_ENDERECO_PRINCIPAL").alias("CmptEndPpl"),
#     col("NM_BAIRRO_PRINCIPAL").alias("BaiEndPpl"),
#     col("CD_CEP_PRINCIPAL").alias("CepEndPpl"),
#     col("NM_MUNICIPIO_PRINCIPAL").alias("MunEndPpl"),
#     col("SG_UF_PRINCIPAL").alias("UfEndPpl"),
#     col("NM_CONTATO_PRINCIPAL").alias("NmCttPpl"),
#     col("NM_DEPARTAMENTO_CONTATO_PRINCIPAL").alias("DptCttPpl"),
#     col("NM_CARGO_CONTATO_PRINCIPAL").alias("CrgCttPpl"),
#     col("NR_DDD_TELEFONE_CONTATO_PRINCIPAL").alias("DddTelCttPpl"),
#     col("NR_TELEFONE_CONTATO_PRINCIPAL").alias("NrTelCttPpl"),
#     col("NR_RAMAL_TELEFONE_CONTATO_PRINCIPAL").alias("RmalTelCttPpl"),
#     col("DS_EMAIL_CONTATO_PRINCIPAL").alias("EmaiCttPpl"),
#     col("NM_DEPART_ATEND_CONS_PRINCIPAL").alias("DptAtdtCsmoPpl"),
    
#     #col("TP_TELEFONE_ATEND_CONS_PRINCIPAL").alias("TipTelAtdtCsmoPpl"),
#     lit("ACESSO DO EXTERIOR").alias("TipTelAtdtCsmoPpl"),

#     col("CD_PAIS_TELEFONE_ATEND_CONS_PRINCIPAL").alias("CdPaisTelAtdtCsmoPpl"),
    
#     #col("NR_DDD_TELEFONE_ATEND_CONS_PRINCIPAL").alias("DddTelAtdtCsmoPpl"),
#     lit("90").alias("DddTelAtdtCsmoPpl"),

#     col("NR_TELEFONE_ATEND_CONS_PRINCIPAL").alias("NrTelAtdtCsmoPpl"),
#     col("DS_EMAIL_ATEND_CONS_PRINCIPAL").alias("EmaiAtdtCsmoPpl"),
#     col("NM_AUTORIZADO_LIMINAR_PRINCIPAL").alias("NmAutdLmnrPpl"),
#     col("CD_CPF_AUTORIZADO_LIMINAR_PRINCIPAL").alias("CpfAutdLmnrPpl"),
#     col("NR_DDD_TELEFONE_AUTORIZADO_LIMINAR_PRINCIPAL").alias("DddTelAutdLmnrPpl"),
#     col("NR_TELEFONE_AUTORIZADO_LIMINAR_PRINCIPAL").alias("NrTelAutdLmnrPpl"),
#     col("NR_RAMAL_TELEFONE_AUTORIZADO_LIMINAR_PRINCIPAL").alias("RmalTelAutdLmnrPpl"),
#     col("DS_EMAIL_AUTORIZADO_LIMINAR_PRINCIPAL").alias("EmaiAutdLmnrPpl")
# )

# try:
#     # Aqui você pode colocar qualquer operação de criação de DataFrame, caso seja necessário
#     # Exemplo de criação de DataFrame (descomente se necessário)
#     # sdf = spark.createDataFrame(data)
    
#     logger.info("Instanciando o XMLGeneratorUtility e PyXMLGenerator...")

#     xml_util = XMLGeneratorUtility(spark)
#     xml_framework = PyXMLGenerator(spark)
    
#     # Carregando as configurações do XML
#     logger.info(f"Carregando configurações da tabela {xml_util.Parameters.Tables.CONFIG.value}...")
#     xml_util.load_config(xml_util.Parameters.Tables.CONFIG.value)
#     logger.info(f"Configurações carregadas com sucesso da tabela {xml_util.Parameters.Tables.CONFIG.value}")

#     # Lógica de criação do número do lote e sequência de remessa
#     unique_batch_number = int(datetime.now().strftime("%Y%m%d"))
#     file = 1
#     seqrms = f"{file:05d}"

#     # Gerando o XML com os parâmetros
#     logger.info(f"Iniciando o processo de geração do XML para o arquivo {xml_util.Parameters.FilePrefix.FILE_109.value}...")
#     xml_framework.xml_generator_process(df_109,
#                                           xml_util.Parameters.FilePrefix.FILE_109.value, 
#                                           unique_batch_number, 
#                                           seqrms)
    
# except Exception as e:
#     logger.error(f"Ocorreu um erro ao tentar carregar a configuração ou processar o XML: {str(e)}")