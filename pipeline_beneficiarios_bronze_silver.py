# Databricks notebook source
from pyspark.sql import SparkSession
from pyspark.sql.functions import upper, trim, col , regexp_replace, when, length, concat, substring, lit
from pyspark.sql.functions import to_date

# COMMAND ----------

df = spark.read.format("csv") \
    .option("header", "true") \
    .option("delimiter", ";") \
    .load("/Volumes/workspace/default/files/bronze/pda-024-icb-TO-2025_08.csv")

# COMMAND ----------

display(df)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS silver.tb_beneficiarios_refined (
# MAGIC  ID_CMPT_MOVEL STRING COMMENT 'Competência',
# MAGIC  CD_OPERADORA BIGINT COMMENT 'Código da operadora',
# MAGIC  NM_RAZAO_SOCIAL STRING COMMENT 'Razão social da operadora',
# MAGIC  NR_CNPJ STRING COMMENT 'CNPJ da operadora',
# MAGIC  MODALIDADE_OPERADORA STRING COMMENT 'Modalidade da operadora',
# MAGIC  SG_UF STRING COMMENT 'Sigla do estado',
# MAGIC  CD_MUNICIPIO BIGINT COMMENT 'Código do município',
# MAGIC  NM_MUNICIPIO STRING COMMENT 'Nome do município',
# MAGIC  TP_SEXO STRING COMMENT 'Sexo do beneficiário',
# MAGIC  DE_FAIXA_ETARIA STRING COMMENT 'Faixa etária',
# MAGIC  DE_FAIXA_ETARIA_REAJ STRING COMMENT 'Faixa etária para reajuste',
# MAGIC  CD_PLANO STRING COMMENT 'Código do plano',
# MAGIC  TP_VIGENCIA_PLANO STRING COMMENT 'Tipo de vigência do plano',
# MAGIC  DE_CONTRATACAO_PLANO STRING COMMENT 'Tipo de contratação',
# MAGIC  DE_SEGMENTACAO_PLANO STRING COMMENT 'Segmentação do plano',
# MAGIC  DE_ABRG_GEOGRAFICA_PLANO STRING COMMENT 'Abrangência geográfica',
# MAGIC  COBERTURA_ASSIST_PLAN STRING COMMENT 'Cobertura assistencial',
# MAGIC  TIPO_VINCULO STRING COMMENT 'Tipo de vínculo',
# MAGIC  QT_BENEFICIARIO_ATIVO INTEGER COMMENT 'Qtd. beneficiários ativos',
# MAGIC  QT_BENEFICIARIO_ADERIDO INTEGER COMMENT 'Qtd. beneficiários aderidos',
# MAGIC  QT_BENEFICIARIO_CANCELADO INTEGER COMMENT 'Qtd. beneficiários cancelados',
# MAGIC  DT_CARGA DATE COMMENT 'Data de carga',
# MAGIC  DT_PARTICAO DATE COMMENT 'Data de partição'
# MAGIC )
# MAGIC USING DELTA
# MAGIC PARTITIONED BY (DT_PARTICAO)

# COMMAND ----------

df.printSchema()

# COMMAND ----------

# ajustando a tipagem dos dados
df = df.withColumn("QT_BENEFICIARIO_ATIVO", col("QT_BENEFICIARIO_ATIVO").cast("int")) \
       .withColumn("QT_BENEFICIARIO_ADERIDO", col("QT_BENEFICIARIO_ADERIDO").cast("int")) \
       .withColumn("QT_BENEFICIARIO_CANCELADO", col("QT_BENEFICIARIO_CANCELADO").cast("int")) \
       .withColumn("DT_CARGA", col("DT_CARGA").cast("date")) \
       .withColumn("CD_OPERADORA", col("CD_OPERADORA").cast("bigint")) \
       .withColumn("CD_MUNICIPIO", col("CD_MUNICIPIO").cast("bigint"))
           

# COMMAND ----------

# Evita inconsistência tipo "sp", "SP", "Sp"
df = df.withColumn("SG_UF", upper(trim(col("SG_UF"))))

# COMMAND ----------

#verifica duplicadas de todas as colunas
df = df.dropDuplicates()

# COMMAND ----------


#Mascara para CNPJ
df = df.withColumn(
    "NR_CNPJ",
    concat(
        substring(col("NR_CNPJ"), 1, 2), lit("."),
        substring(col("NR_CNPJ"), 3, 3), lit("."),
        substring(col("NR_CNPJ"), 6, 3), lit("/"),
        substring(col("NR_CNPJ"), 9, 4), lit("-"),
        substring(col("NR_CNPJ"), 13, 2)
    )
)

# COMMAND ----------

#campo para particao
df = df.withColumn("DT_PARTICAO", to_date(col("DT_CARGA")))

# COMMAND ----------

ordem_colunas = [
  'ID_CMPT_MOVEL',
  'CD_OPERADORA',
  'NM_RAZAO_SOCIAL',
  'NR_CNPJ',
  'MODALIDADE_OPERADORA',
  'SG_UF',
  'CD_MUNICIPIO',
  'NM_MUNICIPIO',
  'TP_SEXO',
  'DE_FAIXA_ETARIA',
  'DE_FAIXA_ETARIA_REAJ',
  'CD_PLANO',
  'TP_VIGENCIA_PLANO',
  'DE_CONTRATACAO_PLANO',
  'DE_SEGMENTACAO_PLANO',
  'DE_ABRG_GEOGRAFICA_PLANO',
  'COBERTURA_ASSIST_PLAN',
  'TIPO_VINCULO',
  'QT_BENEFICIARIO_ATIVO',
  'QT_BENEFICIARIO_ADERIDO',
  'QT_BENEFICIARIO_CANCELADO',
  'DT_CARGA',
  'DT_PARTICAO'
]

# Reordena o DataFrame
df = df.select(ordem_colunas)

# Mostra o resultado
display(df)

# COMMAND ----------

#utilizar insert into é necessario colocoar as colunas na ordem da tabela.
df.write.format("delta") \
  .mode("overwrite") \
  .option("partitionOverwriteMode","dynamic") \
  .insertInto("silver.tb_beneficiarios_refined")

# COMMAND ----------

df.count()