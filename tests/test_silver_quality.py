import argparse
import inspect
import logging
import os
import sys

# Impede o Python de tentar criar __pycache__ no /Workspace
sys.dont_write_bytecode = True

import pyspark.sql.functions as F
import pytest
from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    return SparkSession.builder.getOrCreate()


@pytest.fixture(scope="session")
def catalog() -> str:
    return os.environ.get("CATALOG", "dev_cnpj_data_lakehouse_v3")


# ==============================================================================
# 1. TESTES DE UNICIDADE (BRONZE E SILVER)
# ==============================================================================


@pytest.mark.parametrize(
    "tabela,colunas_pk",
    [
        # Silver - Tabelas de Domínio
        ("silver.motivos", ["codigo"]),
        ("silver.qualificacoes", ["codigo"]),
        ("silver.naturezas", ["codigo"]),
        ("silver.paises", ["codigo"]),
        ("silver.cnaes", ["codigo"]),
        ("silver.municipios", ["codigo"]),
        # Silver - Tabelas Principais
        ("silver.empresas", ["cnpj_basico"]),
        ("silver.simples", ["cnpj_basico"]),
        ("silver.estabelecimentos", ["cnpj_basico", "cnpj_ordem", "cnpj_dv"]),
    ],
)
def test_unicidade_chaves_primarias(spark, catalog, tabela, colunas_pk):
    full_table = f"{catalog}.{tabela}"
    df = spark.read.table(full_table)

    duplicados = df.groupBy(*colunas_pk).agg(F.count("*").alias("qtd")).filter(F.col("qtd") > 1).limit(5)
    amostra_duplicados = [row.asDict() for row in duplicados.collect()]

    logger.info(f"[Unicidade] Verificação concluída em {full_table} para chave {colunas_pk}")

    assert len(amostra_duplicados) == 0, (
        f"Existem chaves duplicadas na tabela {full_table} ({colunas_pk}). Exemplos: {amostra_duplicados}"
    )


# ==============================================================================
# 2. TESTES DE INTEGRIDADE REFERENCIAL (SILVER)
# ==============================================================================


@pytest.mark.parametrize(
    "tabela_filha,coluna_fk,tabela_pai,coluna_pk,estrito",
    [
        # Relacionamentos de Estabelecimentos
        ("silver.estabelecimentos", "motivo_situacao_cadastral", "silver.motivos", "codigo", False),
        ("silver.estabelecimentos", "pais", "silver.paises", "codigo", False),
        ("silver.estabelecimentos", "cnae_fiscal_principal", "silver.cnaes", "codigo", True),
        ("silver.estabelecimentos", "municipio", "silver.municipios", "codigo", True),
        ("silver.estabelecimentos", "cnpj_basico", "silver.empresas", "cnpj_basico", True),
        # Relacionamentos de Empresas
        ("silver.empresas", "natureza_juridica", "silver.naturezas", "codigo", True),
        ("silver.empresas", "qualificacao_responsavel", "silver.qualificacoes", "codigo", False),
        # Relacionamentos de Sócios
        ("silver.socios", "cnpj_basico", "silver.empresas", "cnpj_basico", True),
        ("silver.socios", "qualificacao", "silver.qualificacoes", "codigo", True),
        ("silver.socios", "pais", "silver.paises", "codigo", False),
        ("silver.socios", "qualificacao_representante", "silver.qualificacoes", "codigo", True),
        # Relacionamentos de Simples
        ("silver.simples", "cnpj_basico", "silver.empresas", "cnpj_basico", False),
    ],
)
def test_integridade_referencial_silver(spark, catalog, tabela_filha, coluna_fk, tabela_pai, coluna_pk, estrito):
    full_filha = f"{catalog}.{tabela_filha}"
    full_pai = f"{catalog}.{tabela_pai}"

    df_filha = (
        spark.read.table(full_filha).select(F.col(coluna_fk).alias("fk")).filter(F.col("fk").isNotNull()).distinct()
    )
    df_pai = spark.read.table(full_pai).select(F.col(coluna_pk).alias("pk"))

    orfaos = df_filha.join(df_pai, df_filha["fk"] == df_pai["pk"], how="left_anti").limit(5)
    lista_orfaos = [row["fk"] for row in orfaos.collect()]

    msg = (
        f"Chaves órfãs encontradas em {full_filha}.{coluna_fk} sem correspondência em "
        f"{full_pai}.{coluna_pk}. Exemplos: {lista_orfaos}"
    )

    if estrito:
        assert len(lista_orfaos) == 0, msg
    elif lista_orfaos:
        logger.warning(f"[AVISO - Não Bloqueante] {msg}")


def test_integridade_cnae_secundaria(spark, catalog):
    full_estab = f"{catalog}.silver.estabelecimentos"
    full_cnaes = f"{catalog}.silver.cnaes"

    df_cnaes_explodidos = (
        spark.read.table(full_estab)
        .select("cnae_fiscal_secundaria")
        .filter(F.col("cnae_fiscal_secundaria").isNotNull())
        .select(F.explode(F.split(F.col("cnae_fiscal_secundaria"), ",")).alias("cnae"))
        .distinct()
    )
    df_cnaes_dominio = spark.read.table(full_cnaes).select(F.col("codigo").alias("pk"))

    orfaos = df_cnaes_explodidos.join(
        df_cnaes_dominio,
        df_cnaes_explodidos["cnae"] == df_cnaes_dominio["pk"],
        how="left_anti",
    ).limit(5)
    lista_orfaos = [row["cnae"] for row in orfaos.collect()]

    logger.info(f"[Integridade Referencial] {full_estab}.cnae_fiscal_secundaria -> {full_cnaes}.codigo concluída")

    assert len(lista_orfaos) == 0, f"CNAEs secundários órfãos encontrados em {full_estab}: {lista_orfaos}"


# ==============================================================================
# ENTRYPOINT PARA DATABRICKS SPARK_PYTHON_TASK
# ==============================================================================
if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", default=os.getenv("CATALOG", "dev_cnpj_data_lakehouse_v3"))
    args, pytest_args = parser.parse_known_args()

    # Repassa o catálogo resolvido via variável de ambiente para a fixture
    os.environ["CATALOG"] = args.catalog

    try:
        current_file = __file__
    except NameError:
        current_file = inspect.getfile(inspect.currentframe())

    # Garante que o diretório do projeto esteja no sys.path caso precise importar módulos locais
    project_root = os.path.dirname(os.path.dirname(os.path.abspath(current_file)))
    if project_root not in sys.path:
        sys.path.insert(0, project_root)

    # -v: verbose
    # -p no:cacheprovider: evita criação de .pytest_cache no Workspace
    # --assert=plain: evita criação de __pycache__ durante reescrita de asserts
    exit_code = pytest.main(
        [
            current_file,
            "-v",
            "-p",
            "no:cacheprovider",
            "--assert=plain",
            "-W",
            "ignore::DeprecationWarning",
            *pytest_args,
        ]
    )
    if exit_code != 0:
        raise RuntimeError(f"Falha nos testes de qualidade da Silver (pytest exit_code={exit_code})")
