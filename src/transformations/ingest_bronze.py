from pyspark import pipelines as dp
from pyspark.sql import functions as F

VOLUME_PATH = spark.conf.get("OUTPUT_FOLDER")

COMENTARIOS_TABELAS = {
    "Empresas": "Empresas (Dados cadastrais básicos)",
    "Estabelecimentos": "Estabelecimentos (Filiais, endereços e situação cadastral)",
    "Socios": "Sócios (Quadro societário e administradores)",
    "Simples": "Simples Nacional e MEI",
    "Cnaes": "Tabela de domínio - CNAEs",
    "Motivos": "Tabela de domínio - Motivos de situação cadastral",
    "Municipios": "Tabela de domínio - Municípios",
    "Naturezas": "Tabela de domínio - Naturezas jurídicas",
    "Paises": "Tabela de domínio - Países",
    "Qualificacoes": "Tabela de domínio - Qualificações de sócios",
}


def registrar_tabela_bronze(prefixo: str) -> None:
    nome_tabela = prefixo.lower()
    comentario = COMENTARIOS_TABELAS.get(prefixo, f"Tabela bruta: {prefixo}")

    @dp.table(
        name=nome_tabela,
        comment=comentario,
        table_properties={"quality": "bronze"},
    )
    def _tabela():
        return (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("cloudFiles.inferColumnTypes", "false")
            .option("header", "false")
            .option("sep", ";")
            .option("quote", '"')
            .option("escape", '"')
            .option("multiLine", "true")
            .option("encoding", "ISO-8859-1")
            .option("pathGlobFilter", f"{prefixo}*.csv")
            .load(VOLUME_PATH)
            .withColumn("_arquivo_origem", F.col("_metadata.file_path"))
            .withColumn("_data_modificacao_arquivo", F.col("_metadata.file_modification_time"))
            .withColumn("_data_ingestao", F.current_timestamp())
        )


for prefixo in sorted(COMENTARIOS_TABELAS.keys()):
    registrar_tabela_bronze(prefixo)
