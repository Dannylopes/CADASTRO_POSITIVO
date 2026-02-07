# Databricks notebook source
# MAGIC %md
# MAGIC > **Processo de Geração da tabela de configuração**
# MAGIC
# MAGIC | Camada      | Domínio     | Entidade    |
# MAGIC | ----------  | ----------  | ----------  |
# MAGIC | Serving     | Configuração      | tb_cadpos_codigos_ocorrencias     |
# MAGIC
# MAGIC
# MAGIC > *Histórico de Alterações*
# MAGIC
# MAGIC | Time      | Projeto               | Autor                                   | Data               | Descrição                                                              |
# MAGIC |-----------|-----------------------|-----------------------------------------|--------------------|------------------------------------------------------------------------|
# MAGIC | ESS       | Cadastro Positivo     | Daniel Mota Lopes|   19/11/2025       | Desenvolvimento inicial do notebook                                    |
# MAGIC
# MAGIC
# MAGIC

# COMMAND ----------

# DBTITLE 1,Importando bibliotecas
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import col, lit, concat, when, current_timestamp, date_format, current_date, date_format
from pyspark.sql.types import StructType, StructField, StringType, LongType, TimestampType


# COMMAND ----------

# DBTITLE 1,Inicia a sessão do spark
spark = SparkSession.getActiveSession()

if not spark:
    spark = SparkSession.builder.appName("ConfigCadPos").getOrCreate()
else:
    print("Sessão Spark existente foi reutilizada.")


# COMMAND ----------

# DBTITLE 1,Carregando o notebook de constantes
# MAGIC %run /Repos/NIE/NIE_DATABRICKS/15-LOADER/LIB/loader_constants

# COMMAND ----------

# MAGIC %run ../XML_GENERATOR/UTILITY/xml_generator_utility

# COMMAND ----------

# TABELA A SER CRIADA
tabela = "tb_cadpos_codigos_ocorrencias"

xml_util = XMLGeneratorUtility(spark)

cadpos_schema = xml_util.Parameters.Schemas.SCHEMA.value
table_name = f"{LoaderConstants.DEFAULT_CATALOG}.{cadpos_schema}.{tabela}"
logger.info(f" TABELA A SER CRIADA: '{table_name}'")

# COMMAND ----------

# DE-PARA DE CÓDIGOS DE OCORRÊNCIAS E SUAS DESCRIÇÕES. BASEADO NO LAYOUT ENVIADO PELOS GBD's NA PLANILHA COM O DICIONÁRIO DE DADOS:
# https://comgascloud.sharepoint.com/:x:/s/NIE_DEV/IQAwVu2KhQGbTZoxW82AGE-iAX5LiGufORe7HJ28OrjiNg4?e=FdKTn8

ocorrencias = [
    (0,	"Processamento concluído com sucesso"),
    (1,	"Cliente/operação não localizado na base da IF / Cliente sem operação na IF"),
    (2,	"Cliente com autorização acolhida em não IF"),
    (3,	"Cliente com liminar apresentada na IF"),
    (4,	"Cliente com contestação / impugnação na IF"),
    (5,	"Contestação não reconhecida pela IF - cliente/operação não localizado na base da IF"),
    (6,	"Cliente com indício de inconsistência cadastral"),
    (7,	"Contestação Acatada"),
    (8,	"Contestação Não Acatada"),
    (100, "Data da remessa inválida"),
    (101, "CNPJ da IF inválido"),
    (102, "CNPJ do GBD inválido"),
    (103, "Sequencial da remessa inválido"),
    (104, "Comando da remessa inválido"),
    (105, "Identificador da autorização inválido"),
    (106, "Tipo de autorização/cancelamento inválido"),
    (107, "Comando para autorização/cancelamento inválido"),
    (108, "Informação de compartilhamento com outros GBDs inválida"),
    (109, "Informação de prestadores de serviços continuados inválida"),
    (110, "Informação de autorização para requisição de histórico inválida"),
    (111, "Data/hora de acolhimento inválida"),
    (112, "Tipo do cliente inválido"),
    (113, "Identificação do cliente inválida"),
    (114, "Identificação do cliente inválida"),
    (115, "CNPJ do acolhimento inválido"),
    (116, "CNPJ do GBD para compartilhamento inválido"),
    (117, "Arquivo inválido"),
    (118, "Número único da operação inválido"),
    (119, "Prefixo da agência da operação inválido"),
    (120, "Número do contrato da operação inválido"),
    (121, "Cliente ou operação com contestação pendente de análise"),
    (122, "Tipo de contestação inválido"),
    (123, "Número de remessa inválido"),
    (124, "Tipo da instituição de acolhimento inválido"),
    (125, "Data da consolidação interna inválida"),
    (126, "Natureza da relação inválida"),
    (127, "Indicador de formato de remessa inválido"),
    (128, "Data de contratação inválida"),
    (129, "Código de modalidade inválido"),
    (130, "Data de apuração inválida"),
    (131, "CNPJ da contratação inválido"),
    (132, "Comando da operação inválido"),
    (133, "CNPJ do cliente inválido"),
    (134, "Tipo de restrição inválida"),
    (135, "Código de ocorrência inválido"),
    (136, "Indicador de pré-fixado inválido"),
    (137, "Data de vencimento da última parcela inválida"),
    (138, "Valor contratado futuro inválido"),
    (139, "Quantidade de parcelas inválida"),
    (140, "Informação inválida"),
    (141, "Número da parcela inválida"),
    (142, "Situação da parcela inválido"),
    (143, "Comando inválido"),
    (144, "Tipo de pagamento inválido"),
    (145, "Justificativa de contestação inválida"),
    (146, "Data de pagamento inválida"),
    (147, "Quantidade de parcelas a pagar inválida"),
    (148, "Data de vencimento da parcela inválida"),
    (149, "Valor da parcela inválido"),
    (150, "Data de pagamento da parcela inválida"),
    (151, "Valor de pagamento da parcela inválido"),
    (152, "Data de pagamento avulso inválida"),
    (153, "Valor de pagamento avulso inválido"),
    (154, "Data de vencimento da próxima parcela inválida"),
    (155, "Valor da próxima parcela inválido"),
    (156, "Quantidade de parcelas a vencer inválida"),
    (157, "Saldo devedor inválido"),
    (158, "Data de vencimento da fatura fechada inválida"),
    (159, "Valor total a pagar da fatura fechada inválido"),
    (160, "Valor mínimo a pagar da fatura fechada inválido"),
    (161, "Data de pagamento da fatura fechada inválida"),
    (162, "Valor de pagamento da fatura fechada inválido"),
    (163, "Data de vencimento da fatura futura inválida"),
    (164, "Valor total a pagar da fatura futura inválido"),
    (165, "Valor mínimo a pagar da fatura futura inválido"),
    (166, "Data de vencimento da operação inválida"),
    (167, "Data de fechamento anterior inválida"),
    (168, "Saldo utilizado no fechamento anterior inválido"),
    (169, "Data de fechamento atual inválida"),
    (170, "Saldo utilizado no fechamento atual inválido"),
    (171, "Cliente duplicado"),
    (172, "Operação/parcela inexistente"),
    (173, "Número do grupo inválido"),
    (174, "Código da cota inválido"),
    (175, "Sequência da cota inválida"),
    (176, "Situação da cota inválida"),
    (177, "Valor da obrigação inválido"),
    (178, "Data de contemplação da cota inválida"),
    (179, "Operação rejeitada por erro em outra operação ou nos dados do cliente"),
    (180, "Operação duplicada"),
    (181, "Parcela futura duplicada"),
    (182, "Fechamento duplicado"),
    (183, "A quantidade de parcelas a vencer da parcela futura deve ser menor ou igual a quantidade de parcelas a pagar da operação."),
    (184, "A data de vencimento não pode ser maior que a data de apuração quando a data do pagamento não for informada"),
    (185, "Não pode ocorrer duplicidade de data de vencimento da fatura"),
    (186, "A data de vencimento fatura anterior deve ser menor ou igual a data de apuração"),
    (187, "A data de vencimento fatura futura deve ser maior ou igual a data de apuração"),
    (188, "A data de pagamento da fatura anterior deve ser menor ou igual a data de apuração e maior ou igual a data de contratação"),
    (189, "Autorização duplicada"),
    (190, "Nome inválido"),
    (191, "Número do CPF/CNPJ inválido"),
    (192, "Logradouro do endereço inválido"),
    (193, "Complemento do endereço inválido"),
    (194, "Bairro do endereço inválido"),
    (195, "CEP do endereço inválido"),
    (196, "Município do endereço inválido"),
    (197, "UF do endereço inválido"),
    (198, "Departamento inválido"),
    (199, "DDD do telefone inválido"),
    (200, "Número do telefone inválido"),
    (201, "Email inválido"),
    (202, "Tipo do telefone inválido"),
    (203, "Código do país do telefone inválido"),
    (204, "Dia da semana inválido"),
    (205, "Número de CPF/CNPJ duplicado"),
    (206, "Número de CPF/CNPJ já utilizado"),
    (207, "Comando inválido"),
    (208, "Parcela duplicada"),
    (209, "Periodicidade inválida"),
    (210, "Número do plástico inválido"),
    (211, "Parcela futura não informada"),
    (212, "Número da fatura Inválida"),
    (213, "Número da fatura duplicada"),
    (214, "Tipo de Fatura Inválida"),
    (215, "Tipo de Fatura Duplicada - Mesma Data de Vencimento e o mesmo Tipo de Fatura")
]

schema = StructType([
    StructField("cd_ocorrencia", IntegerType(), False),
    StructField("ds_ocorrencia", StringType(), False)
])

df_cod_ocorrencias = spark.createDataFrame(ocorrencias, schema) \
    .withColumn("dt_hr_carga", current_timestamp())

df_cod_ocorrencias.write.mode("overwrite").format("delta").saveAsTable(table_name)

# COMMAND ----------

# DBTITLE 1,Adicionando comentário na tabela
comentario = "Tabela com os códigos de ocorrências"

command = f"COMMENT ON TABLE {table_name} IS '{comentario}'"
spark.sql(command)