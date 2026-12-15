from pyspark import pipelines as dp
from pyspark.sql import functions as F

bronze_schema = spark.conf.get("BRONZE_SCHEMA")
silver_schema = spark.conf.get("SILVER_SCHEMA")

TABELAS_DOMINIO = {
    "cnaes": {"comentario": "Tabela de domínio - CNAEs com histórico (SCD Type 2)"},
    "motivos": {"comentario": "Tabela de domínio - Motivos de situação cadastral (SCD Type 2)"},
    "municipios": {"comentario": "Tabela de domínio - Municípios com histórico (SCD Type 2)"},
    "naturezas": {"comentario": "Tabela de domínio - Naturezas jurídicas com histórico (SCD Type 2)"},
    "paises": {"comentario": "Tabela de domínio - Países com histórico (SCD Type 2)"},
    "qualificacoes": {"comentario": "Tabela de domínio - Qualificações de sócios com histórico (SCD Type 2)"},
}


def registrar_dominio_silver(nome: str, config: dict) -> None:
    tabela_bronze = f"{bronze_schema}.{nome}"
    view_limpa = f"vw_silver_{nome}_limpa"
    tabela_silver = f"{silver_schema}.{nome}"

    regras_qualidade = {
        "codigo_nao_nulo": "codigo IS NOT NULL AND codigo != ''",
        "descricao_nao_nulo": "descricao IS NOT NULL AND descricao != ''",
    }

    @dp.temporary_view(name=view_limpa)
    @dp.expect_all_or_fail(regras_qualidade)
    def _view_limpa():
        return spark.readStream.table(tabela_bronze).select(
            F.trim(F.col("_c0")).alias("codigo"),
            F.trim(F.col("_c1")).alias("descricao"),
            F.col("_data_modificacao_arquivo"),
            F.col("_data_ingestao"),
        )

    dp.create_streaming_table(
        name=tabela_silver,
        comment=config["comentario"],
        table_properties={"quality": "silver"},
    )

    dp.create_auto_cdc_flow(
        target=tabela_silver,
        source=view_limpa,
        keys=["codigo"],
        sequence_by=F.col("_data_modificacao_arquivo"),
        stored_as_scd_type=2,
        except_column_list=["_data_modificacao_arquivo", "_data_ingestao"],
    )


for nome, config in sorted(TABELAS_DOMINIO.items()):
    registrar_dominio_silver(nome, config)


def registrar_cdc_silver(
    nome: str,
    comentario: str,
    keys: list[str],
    regras_or_fail: dict[str, str],
    regras_warn: dict[str, str],
    expr_select: list,
) -> None:
    tabela_bronze = f"{bronze_schema}.{nome}"
    view_limpa = f"vw_silver_{nome}_limpa"
    tabela_silver = f"{silver_schema}.{nome}"

    @dp.temporary_view(name=view_limpa)
    @dp.expect_all_or_fail(regras_or_fail)
    @dp.expect_all(regras_warn)
    def _view_limpa():
        return spark.readStream.table(tabela_bronze).select(
            *expr_select,
            F.col("_data_modificacao_arquivo"),
            F.col("_data_ingestao"),
        )

    dp.create_streaming_table(
        name=tabela_silver,
        comment=comentario,
        table_properties={"quality": "silver"},
    )

    dp.create_auto_cdc_flow(
        target=tabela_silver,
        source=view_limpa,
        keys=keys,
        sequence_by=F.col("_data_modificacao_arquivo"),
        stored_as_scd_type=2,
        except_column_list=["_data_modificacao_arquivo", "_data_ingestao"],
    )


registrar_cdc_silver(
    nome="socios",
    comentario="Tabela silver - Sócios (SCD Type 2)",
    keys=["cnpj_basico", "cpf_cnpj", "nome_razao_social", "data_entrada_sociedade"],
    regras_or_fail={
        "cnpj_basico": "cnpj_basico IS NOT NULL",
        "identificador": "identificador IS NOT NULL",
        "qualificacao": "qualificacao IS NOT NULL",
        "data_entrada_sociedade": "data_entrada_sociedade IS NOT NULL",
        "representante_legal": "representante_legal IS NOT NULL",
        "qualificacao_representante": "qualificacao_representante IS NOT NULL",
        "faixa_etaria_socio": "faixa_etaria_socio IS NOT NULL",
    },
    regras_warn={
        "nome_razao_social": "nome_razao_social IS NOT NULL",
        "cpf_cnpj": "cpf_cnpj IS NOT NULL",
        "pais": "pais IS NOT NULL",
        "nome_do_representante": "nome_do_representante IS NOT NULL",
    },
    expr_select=[
        F.nullif(F.trim(F.col("_c0")), F.lit("")).cast("string").alias("cnpj_basico"),
        F.nullif(F.trim(F.col("_c1")), F.lit("")).cast("tinyint").alias("identificador"),
        F.nullif(F.trim(F.col("_c2")), F.lit("")).cast("string").alias("nome_razao_social"),
        F.nullif(F.trim(F.col("_c3")), F.lit("")).cast("string").alias("cpf_cnpj"),
        F.nullif(F.trim(F.col("_c4")), F.lit("")).cast("tinyint").alias("qualificacao"),
        F.try_to_date(F.nullif(F.trim(F.col("_c5")), F.lit("")), "yyyyMMdd").alias("data_entrada_sociedade"),
        F.nullif(F.trim(F.col("_c6")), F.lit("")).cast("smallint").alias("pais"),
        F.nullif(F.trim(F.col("_c7")), F.lit("")).cast("string").alias("representante_legal"),
        F.nullif(F.trim(F.col("_c8")), F.lit("")).cast("string").alias("nome_do_representante"),
        F.nullif(F.trim(F.col("_c9")), F.lit("")).cast("tinyint").alias("qualificacao_representante"),
        F.nullif(F.trim(F.col("_c10")), F.lit("")).cast("tinyint").alias("faixa_etaria_socio"),
    ],
)

registrar_cdc_silver(
    nome="simples",
    comentario="Tabela silver - Simples (SCD Type 2)",
    keys=["cnpj_basico"],
    regras_or_fail={
        "cnpj_basico": "cnpj_basico IS NOT NULL",
        "opcao_simples": "opcao_simples IS NOT NULL",
        "data_opcao_simples": "data_opcao_simples IS NOT NULL",
        "opcao_mei": "opcao_mei IS NOT NULL",
    },
    regras_warn={
        "data_exclusao_simples": "data_exclusao_simples IS NOT NULL",
        "data_opcao_mei": "data_opcao_mei IS NOT NULL",
        "data_exclusao_mei": "data_exclusao_mei IS NOT NULL",
    },
    expr_select=[
        F.nullif(F.trim(F.col("_c0")), F.lit("")).cast("string").alias("cnpj_basico"),
        F.nullif(F.trim(F.col("_c1")), F.lit("")).cast("string").alias("opcao_simples"),
        F.try_to_date(F.nullif(F.trim(F.col("_c2")), F.lit("")), "yyyyMMdd").alias("data_opcao_simples"),
        F.try_to_date(F.nullif(F.trim(F.col("_c3")), F.lit("")), "yyyyMMdd").alias("data_exclusao_simples"),
        F.nullif(F.trim(F.col("_c4")), F.lit("")).cast("string").alias("opcao_mei"),
        F.try_to_date(F.nullif(F.trim(F.col("_c5")), F.lit("")), "yyyyMMdd").alias("data_opcao_mei"),
        F.try_to_date(F.nullif(F.trim(F.col("_c6")), F.lit("")), "yyyyMMdd").alias("data_exclusao_mei"),
    ],
)

registrar_cdc_silver(
    nome="empresas",
    comentario="Tabela silver - Empresas (SCD Type 2)",
    keys=["cnpj_basico"],
    regras_or_fail={
        "cnpj_basico": "cnpj_basico IS NOT NULL",
        "natureza_juridica": "natureza_juridica IS NOT NULL",
        "qualificacao_responsavel": "qualificacao_responsavel IS NOT NULL",
        "capital_social": "capital_social IS NOT NULL",
    },
    regras_warn={
        "razao_social": "razao_social IS NOT NULL",
        "porte_empresa": "porte_empresa IS NOT NULL",
        "ente_federativo_responsavel": "ente_federativo_responsavel IS NOT NULL",
    },
    expr_select=[
        F.nullif(F.trim(F.col("_c0")), F.lit("")).cast("string").alias("cnpj_basico"),
        F.nullif(F.trim(F.col("_c1")), F.lit("")).cast("string").alias("razao_social"),
        F.nullif(F.trim(F.col("_c2")), F.lit("")).cast("smallint").alias("natureza_juridica"),
        F.nullif(F.trim(F.col("_c3")), F.lit("")).cast("tinyint").alias("qualificacao_responsavel"),
        F.expr("try_cast(nullif(replace(trim(_c4), ',', '.'), '') as decimal(15, 2))").alias("capital_social"),
        F.nullif(F.trim(F.col("_c5")), F.lit("")).cast("tinyint").alias("porte_empresa"),
        F.nullif(F.trim(F.col("_c6")), F.lit("")).cast("string").alias("ente_federativo_responsavel"),
    ],
)

registrar_cdc_silver(
    nome="estabelecimentos",
    comentario="Tabela silver - Estabelecimentos (SCD Type 2)",
    keys=["cnpj_basico", "cnpj_ordem", "cnpj_dv"],
    regras_or_fail={
        "cnpj_basico": "cnpj_basico IS NOT NULL",
        "cnpj_ordem": "cnpj_ordem IS NOT NULL",
        "cnpj_dv": "cnpj_dv IS NOT NULL",
        "identificador_matriz_filial": "identificador_matriz_filial IS NOT NULL",
        "situacao_cadastral": "situacao_cadastral IS NOT NULL",
        "motivo_situacao_cadastral": "motivo_situacao_cadastral IS NOT NULL",
        "data_inicio_atividade": "data_inicio_atividade IS NOT NULL",
        "cnae_fiscal_principal": "cnae_fiscal_principal IS NOT NULL",
        "logradouro": "logradouro IS NOT NULL",
        "numero": "numero IS NOT NULL",
        "bairro": "bairro IS NOT NULL",
        "uf": "uf IS NOT NULL",
        "municipio": "municipio IS NOT NULL",
    },
    regras_warn={
        "nome_fantasia": "nome_fantasia IS NOT NULL",
        "data_situacao_cadastral": "data_situacao_cadastral IS NOT NULL",
        "cidade_exterior": "cidade_exterior IS NOT NULL",
        "pais": "pais IS NOT NULL",
        "tipo_logradouro": "tipo_logradouro IS NOT NULL",
        "complemento": "complemento IS NOT NULL",
        "cep": "cep IS NOT NULL",
        "ddd_1": "ddd_1 IS NOT NULL",
        "telefone_1": "telefone_1 IS NOT NULL",
        "ddd_2": "ddd_2 IS NOT NULL",
        "telefone_2": "telefone_2 IS NOT NULL",
        "ddd_fax": "ddd_fax IS NOT NULL",
        "fax": "fax IS NOT NULL",
        "email": "email IS NOT NULL",
        "situacao_especial": "situacao_especial IS NOT NULL",
        "data_situacao_especial": "data_situacao_especial IS NOT NULL",
    },
    expr_select=[
        F.nullif(F.trim(F.col("_c0")), F.lit("")).cast("string").alias("cnpj_basico"),
        F.nullif(F.trim(F.col("_c1")), F.lit("")).cast("string").alias("cnpj_ordem"),
        F.nullif(F.trim(F.col("_c2")), F.lit("")).cast("string").alias("cnpj_dv"),
        F.nullif(F.trim(F.col("_c3")), F.lit("")).cast("tinyint").alias("identificador_matriz_filial"),
        F.nullif(F.trim(F.col("_c4")), F.lit("")).cast("string").alias("nome_fantasia"),
        F.expr("try_cast(nullif(trim(_c5), '') as tinyint)").alias("situacao_cadastral"),
        F.expr("try_to_date(nullif(trim(_c6), ''), 'yyyyMMdd')").alias("data_situacao_cadastral"),
        F.expr("try_cast(nullif(trim(_c7), '') as tinyint)").alias("motivo_situacao_cadastral"),
        F.nullif(F.trim(F.col("_c8")), F.lit("")).cast("string").alias("cidade_exterior"),
        F.expr("try_cast(nullif(trim(_c9), '') as smallint)").alias("pais"),
        F.expr("try_to_date(nullif(trim(_c10), ''), 'yyyyMMdd')").alias("data_inicio_atividade"),
        F.nullif(F.trim(F.col("_c11")), F.lit("")).cast("string").alias("cnae_fiscal_principal"),
        F.nullif(
            F.array_join(
                F.array_distinct(
                    F.filter(F.transform(F.split(F.col("_c12"), ","), lambda x: F.trim(x)), lambda x: x != "")
                ),
                ",",
            ),
            F.lit(""),
        ).alias("cnae_fiscal_secundaria"),
        F.nullif(F.trim(F.col("_c13")), F.lit("")).cast("string").alias("tipo_logradouro"),
        F.nullif(F.trim(F.col("_c14")), F.lit("")).cast("string").alias("logradouro"),
        F.nullif(F.trim(F.col("_c15")), F.lit("")).cast("string").alias("numero"),
        F.nullif(F.trim(F.col("_c16")), F.lit("")).cast("string").alias("complemento"),
        F.nullif(F.trim(F.col("_c17")), F.lit("")).cast("string").alias("bairro"),
        F.nullif(F.regexp_replace(F.col("_c18"), "[^0-9]", ""), F.lit("")).alias("cep"),
        F.nullif(F.trim(F.col("_c19")), F.lit("")).cast("string").alias("uf"),
        F.expr("try_cast(nullif(trim(_c20), '') as smallint)").alias("municipio"),
        F.nullif(F.regexp_replace(F.col("_c21"), "[^0-9]", ""), F.lit("")).alias("ddd_1"),
        F.nullif(F.regexp_replace(F.col("_c22"), "[^0-9]", ""), F.lit("")).alias("telefone_1"),
        F.nullif(F.regexp_replace(F.col("_c23"), "[^0-9]", ""), F.lit("")).alias("ddd_2"),
        F.nullif(F.regexp_replace(F.col("_c24"), "[^0-9]", ""), F.lit("")).alias("telefone_2"),
        F.nullif(F.regexp_replace(F.col("_c25"), "[^0-9]", ""), F.lit("")).alias("ddd_fax"),
        F.nullif(F.regexp_replace(F.col("_c26"), "[^0-9]", ""), F.lit("")).alias("fax"),
        F.nullif(F.trim(F.col("_c27")), F.lit("")).cast("string").alias("email"),
        F.nullif(F.trim(F.col("_c28")), F.lit("")).cast("string").alias("situacao_especial"),
        F.expr("try_to_date(nullif(trim(_c29), ''), 'yyyyMMdd')").alias("data_situacao_especial"),
    ],
)
