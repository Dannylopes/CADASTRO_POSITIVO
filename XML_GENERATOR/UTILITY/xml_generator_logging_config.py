# Databricks notebook source
# MAGIC %run /Repos/NIE/NIE_DATABRICKS/15-LOADER/LIB/loader_constants

# COMMAND ----------

# Notebook Framework - Sistema de Logging Centralizado
# Este notebook configura o sistema de logging compartilhado

import logging
import os
from datetime import datetime
from logging.handlers import RotatingFileHandler
import threading

# Configurações Globais
# Configurações sistema de logging
DEFAULT_LOG_PATH = f"/Volumes/{LoaderConstants.DEFAULT_CATALOG}/shared/vl_cadastro_positivo/pyxmlgenerator/logs/"
LOG_LEVEL = logging.INFO
MAX_LOG_SIZE = 10 * 1024 * 1024  # 10MB
BACKUP_COUNT = 5  # Mantém 5 arquivos de backup

# Classe de Gerenciamento de Contexto
class NotebookContext:
    """
    Gerencia o contexto de execução dos notebooks
    Thread-safe para suportar execução paralela
    """
    _instance = None
    _lock = threading.Lock()
    
    def __new__(cls):
        if cls._instance is None:
            with cls._lock:
                if cls._instance is None:
                    cls._instance = super().__new__(cls)
                    cls._instance._context_stack = []
                    cls._instance._execution_id = datetime.now().strftime("%Y%m%d_%H%M%S")
        return cls._instance
    
    def push_context(self, notebook_name):
        """Adiciona um notebook à pilha de contexto"""
        self._context_stack.append(notebook_name)
    
    def pop_context(self):
        """Remove o último notebook da pilha"""
        if self._context_stack:
            self._context_stack.pop()
    
    def get_context_path(self):
        """Retorna o caminho completo de execução"""
        return " -> ".join(self._context_stack) if self._context_stack else "ROOT"
    
    def get_current_notebook(self):
        """Retorna o notebook atual"""
        return self._context_stack[-1] if self._context_stack else "UNKNOWN"
    
    def get_execution_id(self):
        """Retorna o ID único da execução"""
        return self._execution_id


# Formatter Customizado
class SimpleFormatter(logging.Formatter):
    """
    Formatter customizado que usa apenas o notebook atual
    Ignora execution_id e context_path do extra
    """
    def format(self, record):
        # Usa apenas o campo 'notebook' do extra, ignorando os outros
        if hasattr(record, 'notebook'):
            # Mantém apenas o notebook atual
            pass
        else:
            record.notebook = "UNKNOWN"
        
        return super().format(record)


# Logger Centralizado (Singleton)
class CentralizedLogger:
    """
    Logger singleton compartilhado entre todos os notebooks
    Garante que todos os logs sejam direcionados ao mesmo arquivo
    """
    _instance = None
    _lock = threading.Lock()
    _logger = None
    _initialized = False
    _log_filepath = None
    
    def __new__(cls):
        if cls._instance is None:
            with cls._lock:
                if cls._instance is None:
                    cls._instance = super().__new__(cls)
        return cls._instance
    
    def initialize(self, log_path=DEFAULT_LOG_PATH, log_level=LOG_LEVEL):
        """
        Inicializa o logger (chamado apenas uma vez)
        """
        if self._initialized:
            return self._logger
        
        with self._lock:
            if self._initialized:
                return self._logger
            
            # Cria o diretório de logs se não existir
            os.makedirs(log_path, exist_ok=True)
            
            # Cria o logger principal
            self._logger = logging.getLogger("DatabricksLogger")
            self._logger.setLevel(log_level)
            
            # Remove handlers existentes para evitar duplicação
            self._logger.handlers.clear()
            
            # Configuração do contexto
            context = NotebookContext()
            execution_id = context.get_execution_id()
            
            # Nome do arquivo de log com timestamp
            log_filename = f"execution_{execution_id}.log"
            self._log_filepath = os.path.join(log_path, log_filename)
            
            # Handler de arquivo com rotação
            file_handler = RotatingFileHandler(
                self._log_filepath,
                maxBytes=MAX_LOG_SIZE,
                backupCount=BACKUP_COUNT,
                encoding='utf-8'
            )
            file_handler.setLevel(log_level)
            
            # Handler de console
            console_handler = logging.StreamHandler()
            console_handler.setLevel(log_level)
            
            # Formato simplificado: data | nível | notebook | mensagem
            # MESMO FORMATO PARA ARQUIVO E CONSOLE
            formatter = SimpleFormatter(
                fmt='%(asctime)s | %(levelname)s | %(notebook)s | %(message)s',
                datefmt='%Y-%m-%d %H:%M:%S'
            )
            
            file_handler.setFormatter(formatter)
            console_handler.setFormatter(formatter)
            
            # Adiciona handlers
            self._logger.addHandler(file_handler)
            self._logger.addHandler(console_handler)
            
            self._initialized = True
            
            # Log inicial
            self._log_with_context(
                logging.INFO,
                f"Sistema de logging inicializado | Arquivo: {self._log_filepath}"
            )
            
            # Força flush para garantir escrita
            for handler in self._logger.handlers:
                if hasattr(handler, 'flush'):
                    handler.flush()
            
            return self._logger
    
    def _ensure_initialized(self):
        """Garante que o logger está inicializado antes de usar"""
        if not self._initialized or self._logger is None:
            self.initialize()
    
    def _log_with_context(self, level, message):
        """
        Adiciona contexto aos logs
        """
        self._ensure_initialized()
        
        context = NotebookContext()
        # Passa apenas o notebook atual
        extra = {
            'notebook': context.get_current_notebook()
        }
        self._logger.log(level, message, extra=extra)
        
        # Força flush após cada log
        for handler in self._logger.handlers:
            if hasattr(handler, 'flush'):
                handler.flush()
    
    def get_logger(self):
        """Retorna o logger inicializado"""
        self._ensure_initialized()
        return self._logger
    
    def get_log_filepath(self):
        """Retorna o caminho do arquivo de log"""
        return self._log_filepath
    
    def info(self, message):
        """Log nível INFO"""
        self._log_with_context(logging.INFO, message)
    
    def debug(self, message):
        """Log nível DEBUG"""
        self._log_with_context(logging.DEBUG, message)
    
    def warning(self, message):
        """Log nível WARNING"""
        self._log_with_context(logging.WARNING, message)
    
    def error(self, message):
        """Log nível ERROR"""
        self._log_with_context(logging.ERROR, message)
    
    def critical(self, message):
        """Log nível CRITICAL"""
        self._log_with_context(logging.CRITICAL, message)
    
    def exception(self, message):
        """Log de exceção com traceback"""
        self._ensure_initialized()
        
        context = NotebookContext()
        extra = {
            'notebook': context.get_current_notebook()
        }
        self._logger.exception(message, extra=extra)
        
        # Força flush após log de exceção
        for handler in self._logger.handlers:
            if hasattr(handler, 'flush'):
                handler.flush()

# Inicialização do Framework
# Inicializa o contexto e logger
notebook_context = NotebookContext()
logger = CentralizedLogger()

# Inicializa explicitamente o logger
logger.initialize()

# Registra entrada no framework
notebook_context.push_context("notebook_logging")
logger.info("Framework de Logging carregado")

# Funções Auxiliares
def get_logger():
    """
    Função helper para obter o logger em qualquer notebook
    """
    return CentralizedLogger()

def get_log_file_path():
    """
    Retorna o caminho do arquivo de log atual
    """
    logger_instance = CentralizedLogger()
    return logger_instance.get_log_filepath()

def finalize_logging():
    """
    Finaliza o logging (chamado no fim da execução principal)
    """
    logger = CentralizedLogger()
    context = NotebookContext()
    logger.info(f"Execução finalizada | Total de notebooks: {len(context._context_stack)}")
    
    # Força flush final
    logger_instance = logger.get_logger()
    for handler in logger_instance.handlers[:]:
        if hasattr(handler, 'flush'):
            handler.flush()
        handler.close()
        logger_instance.removeHandler(handler)

logger.info("Framework de Logging inicializado com sucesso")
