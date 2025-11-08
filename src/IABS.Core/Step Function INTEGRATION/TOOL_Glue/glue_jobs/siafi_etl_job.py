# ========== Glue ETL: SIAFI/SIGA ==========
# - Leitura: S3 (CSV)
# - Transformação: limpeza, normalização, enriquecimento com tabela de órgãos
# - Escrita: S3 (Parquet) e opcionalmente catálogo Glue para Athena
# - Glue Version: 3.0 | Python 3
# ==========================================

import sys  # Necessário para ler argumentos do Glue Job (sys.argv)
import re   # Para normalização de nomes de colunas
from pyspark.sql import functions as F  # Funções SQL do Spark
from pyspark.sql import types as T      # Tipos de dados do Spark

# Imports específicos do AWS Glue
from awsglue.context import GlueContext                # Contexto Glue sobre Spark
from awsglue.utils import getResolvedOptions           # Parser de argumentos obrigatórios
from awsglue.job import Job                            # Controle do ciclo de vida do Job
from pyspark.context import SparkContext               # Contexto Spark base

# ---------- Helpers para argumentos opcionais ----------
def get_arg(name, default=None):
    """
    Lê argumento do Glue Job no formato --NAME VALUE.
    Se não existir, retorna o default.
    """
    key = f"--{name}"
    if key in sys.argv:
        idx = sys.argv.index(key)
        if idx + 1 < len(sys.argv):
            return sys.argv[idx + 1]
    return default

# ---------- Inicialização Glue/Spark ----------
sc = SparkContext()                   # Cria SparkContext (base)
glueContext = GlueContext(sc)         # Constrói GlueContext em cima do Spark
spark = glueContext.spark_session     # Atalho para SparkSession
job = Job(glueContext)                # Instância do Job Glue (para commit no fim)

# ---------- Argumentos obrigatórios ----------
# O Glue injeta automaticamente --JOB_NAME, mas também aceitamos override
args_required = getResolvedOptions(sys.argv, ["JOB_NAME", "SOURCE_S3_PATH", "DEST_S3_PATH"])

JOB_NAME = args_required["JOB_NAME"]                  # Nome do job (para logs/commit)
SOURCE_S3_PATH = args_required["SOURCE_S3_PATH"]      # Caminho S3 de entrada (CSV)
DEST_S3_PATH = args_required["DEST_S3_PATH"]          # Caminho S3 de saída (Parquet)

# ---------- Argumentos opcionais ----------
OUTPUT_FORMAT = get_arg("OUTPUT_FORMAT", "parquet")   # parquet|orc|csv (padrão parquet)
ORGAOS_S3_PATH = get_arg("ORGAOS_S3_PATH", None)      # Caminho S3 p/ tabela de órgãos (CSV)
CATALOG_DB = get_arg("CATALOG_DB", None)              # DB do Glue Catalog (opcional)
CATALOG_TABLE = get_arg("CATALOG_TABLE", None)        # Tabela do Glue Catalog (opcional)
PARTITION_BY = get_arg("PARTITION_BY", "ano,mes")     # Partições (p.ex. "ano,mes"; vazio = sem partição)
WRITE_MODE = get_arg("WRITE_MODE", "append")          # append|overwrite

print(f"[INFO] JOB_NAME={JOB_NAME}")
print(f"[INFO] SOURCE_S3_PATH={SOURCE_S3_PATH}")
print(f"[INFO] DEST_S3_PATH={DEST_S3_PATH}")
print(f"[INFO] OUTPUT_FORMAT={OUTPUT_FORMAT}")
print(f"[INFO] ORGAOS_S3_PATH={ORGAOS_S3_PATH}")
print(f"[INFO] CATALOG_DB={CATALOG_DB}")
print(f"[INFO] CATALOG_TABLE={CATALOG_TABLE}")
print(f"[INFO] PARTITION_BY={PARTITION_BY}")
print(f"[INFO] WRITE_MODE={WRITE_MODE}")

# ---------- Funções utilitárias de transformação ----------
def sanitize_colname(name: str) -> str:
    """
    Normaliza nome de coluna:
    - minúsculas
    - troca espaços e caracteres inválidos por underline
    - remove duplicados de underline
    """
    n = name.strip().lower()
    n = re.sub(r"[^a-z0-9_]+", "_", n)
    n = re.sub(r"_+", "_", n)
    n = n.strip("_")
    return n

def normalize_money(col):
    """
    Normaliza valores monetários em string para double:
    - remove símbolos e espaços
    - troca vírgula decimal por ponto
    """
    return F.regexp_replace(
        F.regexp_replace(F.regexp_replace(col, r"[^\d,.\-]", ""), ",", "."), r"\s+", ""
    ).cast(T.DoubleType())

def normalize_cnpj(col):
    """
    Deixa apenas dígitos e aplica padding à esquerda para 14 posições.
    """
    only_digits = F.regexp_replace(col, r"\D", "")
    return F.lpad(only_digits, 14, "0")

def to_date_multiformat(col):
    """
    Converte campo de data em formatos comuns (YYYY-MM-DD, DD/MM/YYYY).
    Usa coalesce para tentar mais de um formato.
    """
    return F.coalesce(
        F.to_date(col, "yyyy-MM-dd"),
        F.to_date(col, "dd/MM/yyyy"),
        F.to_date(col, "yyyyMMdd")
    )

# ---------- Leitura do CSV fonte ----------
# Observação: ajuste .option("delimiter",";") se o CSV for separado por ';'
df_raw = (
    spark.read
    .option("header", True)           # Usa a primeira linha como cabeçalho
    .option("inferSchema", True)      # Inferência de tipos (cuidado com performance)
    .csv(SOURCE_S3_PATH)              # Caminho S3 de entrada
)

print(f"[INFO] Linhas lidas da fonte: {df_raw.count()}")

# ---------- Normalização de nomes de coluna ----------
for c in df_raw.columns:
    df_raw = df_raw.withColumnRenamed(c, sanitize_colname(c))

# ---------- Limpeza e tipagem de campos comuns ----------
# Estes nomes são exemplos, ajuste conforme seu layout.
# Tentamos tratar: cnpj, data_emissao/data_lancamento, valor, orgao_codigo.
df = df_raw
if "cnpj" in df.columns:
    df = df.withColumn("cnpj_normalizado", normalize_cnpj(F.col("cnpj")))

# Data: criamos uma coluna 'data_base' como referência
for cand in ["data_emissao", "data_lancamento", "data"]:
    if cand in df.columns:
        df = df.withColumn("data_base", to_date_multiformat(F.col(cand)))
        break
if "data_base" not in df.columns:
    df = df.withColumn("data_base", F.current_date())

# Valor: cria coluna 'valor_num' se existir 'valor' (ou 'valor_liquido' etc.)
for cand in ["valor", "valor_liquido", "valor_total"]:
    if cand in df.columns:
        df = df.withColumn("valor_num", normalize_money(F.col(cand)))
        break

# Código do órgão (p/ex 'orgao_codigo'/'cod_orgao')
orgao_col = None
for cand in ["orgao_codigo", "cod_orgao", "codigo_orgao"]:
    if cand in df.columns:
        orgao_col = cand
        break

# ---------- Enriquecimento com Tabela de Órgãos (S3 CSV) ----------
if ORGAOS_S3_PATH:
    print(f"[INFO] Enriquecendo com ORGAOS_S3_PATH={ORGAOS_S3_PATH}")
    orgaos = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(ORGAOS_S3_PATH)
    )
    # Normaliza colunas de órgãos
    for c in orgaos.columns:
        orgaos = orgaos.withColumnRenamed(c, sanitize_colname(c))

    # Espera-se colunas 'orgao_codigo' e 'orgao_nome' (ajuste conforme seu dicionário)
    # Se tiver outro nome, renomeie aqui:
    if "codigo" in orgaos.columns and "nome" in orgaos.columns:
        orgaos = orgaos.withColumnRenamed("codigo", "orgao_codigo").withColumnRenamed("nome", "orgao_nome")

    if orgao_col and "orgao_codigo" in orgaos.columns:
        df = df.join(orgaos.select("orgao_codigo", "orgao_nome"),
                     df[orgao_col] == orgaos["orgao_codigo"], "left")
    else:
        print("[WARN] Não foi possível enriquecer: colunas de órgão ausentes")
else:
    print("[INFO] ORGAOS_S3_PATH não informado; pulando enriquecimento")

# ---------- Colunas de particionamento (ano, mes) ----------
df = df.withColumn("ano", F.year(F.col("data_base")).cast(T.IntegerType()))
df = df.withColumn("mes", F.lpad(F.month(F.col("data_base")).cast(T.StringType()), 2, "0"))

# ---------- Colunas técnicas ----------
df = df.withColumn("ingestion_ts", F.current_timestamp())  # Carimbo de ingestão

# ---------- Escrita (S3 + opcional Catalog) ----------
partitions = [p.strip() for p in PARTITION_BY.split(",") if p.strip()] if PARTITION_BY else []

if CATALOG_DB and CATALOG_TABLE:
    # Escreve em S3 e atualiza Glue Catalog (tabela externa para Athena)
    print(f"[INFO] Gravando no S3 e atualizando Catálogo Glue: {CATALOG_DB}.{CATALOG_TABLE}")
    sink = glueContext.getSink(
        path=DEST_S3_PATH,
        connection_type="s3",
        updateBehavior="UPDATE_IN_DATABASE",
        partitionKeys=partitions,
        enableUpdateCatalog=True
    )
    sink.setCatalogInfo(catalogDatabase=CATALOG_DB, catalogTableName=CATALOG_TABLE)
    sink.setFormat(OUTPUT_FORMAT)  # parquet|orc|csv
    from awsglue.dynamicframe import DynamicFrame
    ddf = DynamicFrame.fromDF(df, glueContext, "ddf")
    sink.writeFrame(ddf)
else:
    # Escrita apenas em S3 (sem catalogação)
    print(f"[INFO] Gravando somente no S3 em formato {OUTPUT_FORMAT}")
    writer = (
        df.write
        .mode(WRITE_MODE)  # append/overwrite
        .format(OUTPUT_FORMAT)
    )
    if partitions:
        writer = writer.partitionBy(*partitions)
    writer.save(DEST_S3_PATH)

# ---------- Finalização ----------
job.init(JOB_NAME, args_required)  # Registra início/existência do job (boa prática)
job.commit()                       # Commit do job (encerra com sucesso)
print("[INFO] Job concluído com sucesso.")
# Fim do script
# ==========================================    