from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

silver_schema = spark.conf.get("SILVER_SCHEMA")


def ler_silver_ativa(tabela: str):
    """Lê apenas os registros vigentes (SCD Type 2 ativo) da camada Silver."""
    return spark.read.table(f"{silver_schema}.{tabela}").filter(F.col("__END_AT").isNull())


def mapear_fk(col_origem, col_lookup, tipo="tinyint"):
    """Padroniza o tratamento de chaves estrangeiras: -1 (Não Informado), -2 (Não Identificado)."""
    return F.when(col_origem.isNull(), F.lit(-1)).when(col_lookup.isNull(), F.lit(-2)).otherwise(col_lookup).cast(tipo)


# ==============================================================================
# 0. TABELAS DE SENTINELAS (Respaldadas por Delta para evitar INPUT_NOT_IN_DELTA)
# ==============================================================================


@dp.materialized_view(name=f"{silver_schema}._sentinel_padrao", table_properties={"quality": "intermediate"})
def _sentinel_padrao():
    return spark.sql("""
        SELECT -1 AS codigo, 'NÃO INFORMADO' AS descricao
        UNION ALL
        SELECT -2 AS codigo, 'NÃO IDENTIFICADO' AS descricao
    """)


@dp.materialized_view(name=f"{silver_schema}._sentinel_sigla", table_properties={"quality": "intermediate"})
def _sentinel_sigla():
    return spark.sql("""
        SELECT -1 AS codigo, 'NÃO INF.' AS sigla, 'NÃO INFORMADO' AS descricao
        UNION ALL
        SELECT -2 AS codigo, 'NÃO IDENT.' AS sigla, 'NÃO IDENTIFICADO' AS descricao
    """)


@dp.materialized_view(name=f"{silver_schema}._sentinel_ufs", table_properties={"quality": "intermediate"})
def _sentinel_ufs():
    return spark.sql("""
        SELECT -1 AS codigo, 'NÃO INF.' AS sigla, 'NÃO INFORMADO' AS descricao, 'NÃO INFORMADO' AS regiao
        UNION ALL
        SELECT -2 AS codigo, 'NÃO IDENT.' AS sigla, 'NÃO IDENTIFICADO' AS descricao, 'NÃO IDENTIFICADO' AS regiao
    """)


@dp.materialized_view(name=f"{silver_schema}._sentinel_formatado", table_properties={"quality": "intermediate"})
def _sentinel_formatado():
    return spark.sql("""
        SELECT '-1' AS codigo, '--1' AS codigo_formatado, 'NÃO INFORMADO' AS descricao
        UNION ALL
        SELECT '-2' AS codigo, '--2' AS codigo_formatado, 'NÃO IDENTIFICADO' AS descricao
    """)


@dp.materialized_view(name=f"{silver_schema}._sentinel_tempo", table_properties={"quality": "intermediate"})
def _sentinel_tempo():
    return spark.sql("""
        SELECT
            CAST(-1 AS INT) AS sk_id,
            CAST('1900-01-01' AS DATE) AS data_referencia,
            CAST(NULL AS SMALLINT) AS ano,
            CAST(NULL AS TINYINT) AS mes,
            CAST(NULL AS TINYINT) AS dia,
            CAST(NULL AS TINYINT) AS trimestre,
            CAST(NULL AS TINYINT) AS semestre,
            CAST(NULL AS TINYINT) AS dia_semana_numero,
            'Não informado' AS nome_mes,
            'Não informado' AS nome_dia_semana
    """)


def adicionar_linhas_padrao(df, tipo_codigo: str, incluir_sigla: bool = False):
    """Adiciona os registros sentinelas -1 e -2 padronizados a partir de fontes Delta."""
    tabela_sentinel = "_sentinel_sigla" if incluir_sigla else "_sentinel_padrao"
    padroes = spark.read.table(f"{silver_schema}.{tabela_sentinel}")
    return df.unionByName(padroes).withColumn("codigo", F.col("codigo").cast(tipo_codigo))


# ==============================================================================
# 1. FÁBRICAS DE TABELAS DE DOMÍNIO (DRY)
# ==============================================================================

DOMINIOS_SIMPLES = {
    "int_situacoes_cadastrais_motivos": {
        "origem": "motivos",
        "col_codigo": "codigo_motivo",
        "col_descricao": "descricao_motivo",
        "tipo": "smallint",
    },
    "int_qualificacoes": {
        "origem": "qualificacoes",
        "col_codigo": "codigo_qualificacao",
        "col_descricao": "descricao_qualificacao",
        "tipo": "tinyint",
    },
    "int_paises": {
        "origem": "paises",
        "col_codigo": "codigo_pais",
        "col_descricao": "descricao_pais",
        "tipo": "smallint",
    },
    "int_municipios": {
        "origem": "municipios",
        "col_codigo": "codigo_municipio",
        "col_descricao": "descricao_municipio",
        "tipo": "smallint",
    },
}


def registrar_dominio_simples(nome_destino: str, cfg: dict) -> None:
    @dp.materialized_view(
        name=f"{silver_schema}.{nome_destino}",
        table_properties={"quality": "intermediate"},
    )
    def _dominio():
        df = ler_silver_ativa(cfg["origem"]).select(
            F.col(cfg["col_codigo"]).alias("codigo"),
            F.col(cfg["col_descricao"]).alias("descricao"),
        )
        return adicionar_linhas_padrao(df, cfg["tipo"])


for nome_view, config in sorted(DOMINIOS_SIMPLES.items()):
    registrar_dominio_simples(nome_view, config)


DOMINIOS_DISTINTOS = {
    "int_situacoes_especiais": {
        "origem": "estabelecimentos",
        "coluna": "situacao_especial",
        "tipo": "bigint",
    },
    "int_entes_federativos": {
        "origem": "empresas",
        "coluna": "ente_federativo_responsavel",
        "tipo": "bigint",
    },
    "int_cidades_exterior": {
        "origem": "estabelecimentos",
        "coluna": "cidade_exterior",
        "tipo": "bigint",
    },
}


def registrar_dominio_distinto(nome_destino: str, cfg: dict) -> None:
    @dp.materialized_view(
        name=f"{silver_schema}.{nome_destino}",
        table_properties={"quality": "intermediate"},
    )
    def _dominio_distinto():
        col_nome = cfg["coluna"]
        df = (
            ler_silver_ativa(cfg["origem"])
            .filter(F.col(col_nome).isNotNull())
            .select(col_nome)
            .distinct()
            .select(
                F.xxhash64(F.col(col_nome)).alias("codigo"),
                F.col(col_nome).alias("descricao"),
            )
        )
        return adicionar_linhas_padrao(df, cfg["tipo"])


for nome_view, config in sorted(DOMINIOS_DISTINTOS.items()):
    registrar_dominio_distinto(nome_view, config)


# ==============================================================================
# 2. DOMÍNIOS COM REGRAS DE NEGÓCIO ESPECÍFICAS
# ==============================================================================


@dp.materialized_view(name=f"{silver_schema}.int_ufs", table_properties={"quality": "intermediate"})
def int_ufs():
    mapa_estados = F.create_map(
        F.lit("AC"),
        F.lit("Acre"),
        F.lit("AP"),
        F.lit("Amapá"),
        F.lit("AM"),
        F.lit("Amazonas"),
        F.lit("PA"),
        F.lit("Pará"),
        F.lit("RO"),
        F.lit("Rondônia"),
        F.lit("RR"),
        F.lit("Roraima"),
        F.lit("TO"),
        F.lit("Tocantins"),
        F.lit("AL"),
        F.lit("Alagoas"),
        F.lit("BA"),
        F.lit("Bahia"),
        F.lit("CE"),
        F.lit("Ceará"),
        F.lit("MA"),
        F.lit("Maranhão"),
        F.lit("PB"),
        F.lit("Paraíba"),
        F.lit("PE"),
        F.lit("Pernambuco"),
        F.lit("PI"),
        F.lit("Piauí"),
        F.lit("RN"),
        F.lit("Rio Grande do Norte"),
        F.lit("SE"),
        F.lit("Sergipe"),
        F.lit("DF"),
        F.lit("Distrito Federal"),
        F.lit("GO"),
        F.lit("Goiás"),
        F.lit("MT"),
        F.lit("Mato Grosso"),
        F.lit("MS"),
        F.lit("Mato Grosso do Sul"),
        F.lit("ES"),
        F.lit("Espírito Santo"),
        F.lit("MG"),
        F.lit("Minas Gerais"),
        F.lit("RJ"),
        F.lit("Rio de Janeiro"),
        F.lit("SP"),
        F.lit("São Paulo"),
        F.lit("PR"),
        F.lit("Paraná"),
        F.lit("RS"),
        F.lit("Rio Grande do Sul"),
        F.lit("SC"),
        F.lit("Santa Catarina"),
        F.lit("EX"),
        F.lit("Exterior"),
    )

    ufs_distintas = ler_silver_ativa("estabelecimentos").filter(F.col("uf").isNotNull()).select("uf").distinct()

    ufs_codificadas = ufs_distintas.select(
        F.xxhash64("uf").alias("codigo"),
        F.col("uf").alias("sigla"),
        mapa_estados[F.col("uf")].alias("descricao"),
        F.when(F.col("uf").isin("AC", "AP", "AM", "PA", "RO", "RR", "TO"), "NORTE")
        .when(F.col("uf").isin("AL", "BA", "CE", "MA", "PB", "PE", "PI", "RN", "SE"), "NORDESTE")
        .when(F.col("uf").isin("DF", "GO", "MT", "MS"), "CENTRO-OESTE")
        .when(F.col("uf").isin("ES", "MG", "RJ", "SP"), "SUDESTE")
        .when(F.col("uf").isin("PR", "RS", "SC"), "SUL")
        .when(F.col("uf") == "EX", "EXTERIOR")
        .alias("regiao"),
    )

    linhas_padrao = spark.read.table(f"{silver_schema}._sentinel_ufs")

    return ufs_codificadas.unionByName(linhas_padrao).withColumn("codigo", F.col("codigo").cast("bigint"))


@dp.materialized_view(name=f"{silver_schema}.int_tipos_pessoas", table_properties={"quality": "intermediate"})
def int_tipos_pessoas():
    mapa = F.create_map(
        F.lit(1),
        F.lit("PESSOA FÍSICA"),
        F.lit(2),
        F.lit("PESSOA JURÍDICA"),
        F.lit(3),
        F.lit("ESTRANGEIRO"),
    )
    df = (
        ler_silver_ativa("socios")
        .filter(F.col("identificador").isNotNull())
        .select(F.col("identificador").alias("codigo"), mapa[F.col("identificador")].alias("descricao"))
        .distinct()
    )
    return adicionar_linhas_padrao(df, "tinyint")


@dp.materialized_view(name=f"{silver_schema}.int_tipos_estabelecimentos", table_properties={"quality": "intermediate"})
def int_tipos_estabelecimentos():
    mapa = F.create_map(F.lit(1), F.lit("MATRIZ"), F.lit(2), F.lit("FILIAL"))
    df = (
        ler_silver_ativa("estabelecimentos")
        .filter(F.col("identificador_matriz_filial").isNotNull())
        .select(
            F.col("identificador_matriz_filial").alias("codigo"),
            mapa[F.col("identificador_matriz_filial")].alias("descricao"),
        )
        .distinct()
    )
    return adicionar_linhas_padrao(df, "tinyint")


@dp.materialized_view(name=f"{silver_schema}.int_situacoes_cadastrais", table_properties={"quality": "intermediate"})
def int_situacoes_cadastrais():
    mapa = F.create_map(
        F.lit(1),
        F.lit("NULA"),
        F.lit(2),
        F.lit("ATIVA"),
        F.lit(3),
        F.lit("SUSPENSA"),
        F.lit(4),
        F.lit("INAPTA"),
        F.lit(8),
        F.lit("BAIXADA"),
    )
    df = (
        ler_silver_ativa("estabelecimentos")
        .filter(F.col("situacao_cadastral").isNotNull())
        .select(F.col("situacao_cadastral").alias("codigo"), mapa[F.col("situacao_cadastral")].alias("descricao"))
        .distinct()
    )
    return adicionar_linhas_padrao(df, "tinyint")


@dp.materialized_view(name=f"{silver_schema}.int_portes_empresas", table_properties={"quality": "intermediate"})
def int_portes_empresas():
    mapa_sigla = F.create_map(F.lit(1), F.lit("ME"), F.lit(3), F.lit("EPP"), F.lit(5), F.lit("DEMAIS"))
    mapa_desc = F.create_map(
        F.lit(1),
        F.lit("MICRO EMPRESA"),
        F.lit(3),
        F.lit("EMPRESA DE PEQUENO PORTE"),
        F.lit(5),
        F.lit("DEMAIS"),
    )
    df = (
        ler_silver_ativa("empresas")
        .filter(F.col("porte_empresa").isNotNull())
        .select(
            F.col("porte_empresa").alias("codigo"),
            mapa_sigla[F.col("porte_empresa")].alias("sigla"),
            mapa_desc[F.col("porte_empresa")].alias("descricao"),
        )
        .distinct()
    )
    return adicionar_linhas_padrao(df, "tinyint", incluir_sigla=True)


@dp.materialized_view(name=f"{silver_schema}.int_faixas_etarias_socios", table_properties={"quality": "intermediate"})
def int_faixas_etarias_socios():
    mapa_faixas = F.create_map(
        F.lit(0),
        F.lit("não se aplica"),
        F.lit(1),
        F.lit("0 a 12 anos"),
        F.lit(2),
        F.lit("13 a 20 anos"),
        F.lit(3),
        F.lit("21 a 30 anos"),
        F.lit(4),
        F.lit("31 a 40 anos"),
        F.lit(5),
        F.lit("41 a 50 anos"),
        F.lit(6),
        F.lit("51 a 60 anos"),
        F.lit(7),
        F.lit("61 a 70 anos"),
        F.lit(8),
        F.lit("71 a 80 anos"),
        F.lit(9),
        F.lit("maiores de 80 anos"),
    )
    df = (
        ler_silver_ativa("socios")
        .filter(F.col("faixa_etaria_socio").isNotNull())
        .select(
            F.col("faixa_etaria_socio").alias("codigo"), mapa_faixas[F.col("faixa_etaria_socio")].alias("descricao")
        )
        .distinct()
    )
    linhas_padrao = spark.read.table(f"{silver_schema}._sentinel_padrao").withColumn(
        "descricao", F.lower(F.col("descricao"))
    )
    return df.unionByName(linhas_padrao).withColumn("codigo", F.col("codigo").cast("tinyint"))


@dp.materialized_view(name=f"{silver_schema}.int_naturezas", table_properties={"quality": "intermediate"})
def int_naturezas():
    cod_str = F.col("codigo_natureza_juridica").cast("string")
    df = ler_silver_ativa("naturezas").select(
        F.col("codigo_natureza_juridica").alias("codigo"),
        F.concat(F.substring(cod_str, 1, 3), F.lit("-"), F.substring(cod_str, 4, 1)).alias("codigo_formatado"),
        F.col("descricao_natureza_juridica").alias("descricao"),
    )
    linhas_padrao = spark.read.table(f"{silver_schema}._sentinel_formatado").select(
        F.col("codigo").cast("smallint").alias("codigo"),
        F.col("descricao").alias("codigo_formatado"),
        F.col("descricao"),
    )
    return df.unionByName(linhas_padrao)


@dp.materialized_view(name=f"{silver_schema}.int_cnaes", table_properties={"quality": "intermediate"})
def int_cnaes():
    cod_str = F.col("codigo_cnae").cast("string")
    df = ler_silver_ativa("cnaes").select(
        cod_str.alias("codigo"),
        F.when(
            F.length(cod_str) == 7,
            F.concat(
                F.substring(cod_str, 1, 2),
                F.lit("."),
                F.substring(cod_str, 3, 2),
                F.lit("-"),
                F.substring(cod_str, 5, 1),
                F.lit("-"),
                F.substring(cod_str, 6, 2),
            ),
        )
        .otherwise(cod_str)
        .alias("codigo_formatado"),
        F.col("descricao_cnae").alias("descricao"),
    )
    linhas_padrao = spark.read.table(f"{silver_schema}._sentinel_formatado")
    return df.unionByName(linhas_padrao)


# ==============================================================================
# 3. ENTIDADES PRINCIPAIS (Com Expectations e Surrogate Keys distribuídas)
# ==============================================================================


@dp.materialized_view(name=f"{silver_schema}.int_simples", table_properties={"quality": "intermediate"})
@dp.expect_all_or_fail({"cnpj_basico_valido": "cnpj_basico IS NOT NULL"})
def int_simples():
    return ler_silver_ativa("simples").select(
        "cnpj_basico",
        "opcao_simples",
        "data_opcao_simples",
        "data_exclusao_simples",
        "opcao_mei",
        "data_opcao_mei",
        "data_exclusao_mei",
    )


@dp.materialized_view(name=f"{silver_schema}.int_empresas", table_properties={"quality": "intermediate"})
@dp.expect_all_or_fail({"cnpj_basico_valido": "cnpj_basico IS NOT NULL"})
def int_empresas():
    cols_completude = [
        "razao_social",
        "natureza_juridica",
        "qualificacao_responsavel",
        "capital_social",
        "porte_empresa",
        "ente_federativo_responsavel",
    ]
    completude = sum(F.when(F.col(c).isNotNull(), 1).otherwise(0) for c in cols_completude)

    janela_dedup = Window.partitionBy("cnpj_basico").orderBy(
        completude.desc(),
        F.col("razao_social").desc_nulls_last(),
    )

    em = (
        ler_silver_ativa("empresas")
        .filter(F.col("cnpj_basico").isNotNull())
        .withColumn("rn", F.row_number().over(janela_dedup))
        .filter(F.col("rn") == 1)
        .drop("rn")
        .alias("em")
    )

    nj = ler_silver_ativa("naturezas").alias("nj")
    q = ler_silver_ativa("qualificacoes").alias("q")
    pe = spark.read.table(f"{silver_schema}.int_portes_empresas").alias("pe")
    ef = spark.read.table(f"{silver_schema}.int_entes_federativos").alias("ef")

    return (
        em.join(nj, F.col("nj.codigo_natureza_juridica") == F.col("em.natureza_juridica"), "left")
        .join(q, F.col("q.codigo_qualificacao") == F.col("em.qualificacao_responsavel"), "left")
        .join(pe, F.col("pe.codigo") == F.col("em.porte_empresa"), "left")
        .join(ef, F.col("ef.descricao") == F.col("em.ente_federativo_responsavel"), "left")
        .select(
            F.col("em.cnpj_basico"),
            F.col("em.razao_social"),
            mapear_fk(F.col("em.natureza_juridica"), F.col("nj.codigo_natureza_juridica"), "smallint").alias(
                "natureza_juridica"
            ),
            mapear_fk(F.col("em.qualificacao_responsavel"), F.col("q.codigo_qualificacao"), "tinyint").alias(
                "qualificacao_responsavel"
            ),
            F.col("em.capital_social"),
            mapear_fk(F.col("em.porte_empresa"), F.col("pe.codigo"), "tinyint").alias("porte_empresa"),
            mapear_fk(F.col("em.ente_federativo_responsavel"), F.col("ef.codigo"), "bigint").alias(
                "ente_federativo_responsavel"
            ),
        )
    )


@dp.materialized_view(name=f"{silver_schema}.int_estabelecimentos", table_properties={"quality": "intermediate"})
@dp.expect_all_or_fail({"sk_id_valido": "sk_id IS NOT NULL", "cnpj_basico_valido": "cnpj_basico IS NOT NULL"})
def int_estabelecimentos():
    e = ler_silver_ativa("estabelecimentos").alias("e")
    te = spark.read.table(f"{silver_schema}.int_tipos_estabelecimentos").alias("te")
    sc = spark.read.table(f"{silver_schema}.int_situacoes_cadastrais").alias("sc")
    scm = spark.read.table(f"{silver_schema}.int_situacoes_cadastrais_motivos").alias("scm")
    me = spark.read.table(f"{silver_schema}.int_cidades_exterior").alias("me")
    p = spark.read.table(f"{silver_schema}.int_paises").alias("p")
    c = spark.read.table(f"{silver_schema}.int_cnaes").alias("c")
    u = spark.read.table(f"{silver_schema}.int_ufs").alias("u")
    mu = spark.read.table(f"{silver_schema}.int_municipios").alias("mu")
    se = spark.read.table(f"{silver_schema}.int_situacoes_especiais").alias("se")

    return (
        e.join(te, F.col("te.codigo") == F.col("e.identificador_matriz_filial"), "left")
        .join(sc, F.col("sc.codigo") == F.col("e.situacao_cadastral"), "left")
        .join(scm, F.col("scm.codigo") == F.col("e.motivo_situacao_cadastral"), "left")
        .join(me, F.col("me.descricao") == F.col("e.cidade_exterior"), "left")
        .join(p, F.col("p.codigo") == F.col("e.pais"), "left")
        .join(c, F.col("c.codigo") == F.col("e.cnae_fiscal_principal"), "left")
        .join(u, F.col("u.sigla") == F.col("e.uf"), "left")
        .join(mu, F.col("mu.codigo") == F.col("e.municipio"), "left")
        .join(se, F.col("se.descricao") == F.col("e.situacao_especial"), "left")
        .select(
            F.xxhash64("e.cnpj_basico", "e.cnpj_ordem", "e.cnpj_dv").alias("sk_id"),
            F.col("e.cnpj_basico"),
            F.col("e.cnpj_ordem"),
            F.col("e.cnpj_dv"),
            mapear_fk(F.col("e.identificador_matriz_filial"), F.col("te.codigo"), "tinyint").alias(
                "identificador_matriz_filial"
            ),
            F.col("e.nome_fantasia"),
            mapear_fk(F.col("e.situacao_cadastral"), F.col("sc.codigo"), "tinyint").alias("situacao_cadastral"),
            F.col("e.data_situacao_cadastral"),
            mapear_fk(F.col("e.motivo_situacao_cadastral"), F.col("scm.codigo"), "tinyint").alias(
                "motivo_situacao_cadastral"
            ),
            mapear_fk(F.col("e.cidade_exterior"), F.col("me.codigo"), "bigint").alias("cidade_exterior"),
            F.when(F.col("p.codigo").isNotNull(), F.col("e.pais").cast("smallint"))
            .when(F.col("p.codigo").isNull() & (F.col("mu.codigo") != 9707), F.lit(105).cast("smallint"))
            .when(F.col("p.codigo").isNull() & (F.col("mu.codigo") == 9707), F.lit(-2).cast("smallint"))
            .otherwise(F.lit(-1).cast("smallint"))
            .alias("pais"),
            F.col("e.data_inicio_atividade"),
            F.when(F.col("e.cnae_fiscal_principal").isNull(), F.lit("-1"))
            .when(F.col("c.codigo").isNull(), F.lit("-2"))
            .otherwise(F.col("c.codigo"))
            .alias("cnae_fiscal_principal"),
            F.col("e.cnae_fiscal_secundaria"),
            F.col("e.tipo_logradouro"),
            F.col("e.logradouro"),
            F.col("e.numero"),
            F.col("e.complemento"),
            F.col("e.bairro"),
            F.col("e.cep"),
            mapear_fk(F.col("e.uf"), F.col("u.codigo"), "bigint").alias("uf"),
            mapear_fk(F.col("e.municipio"), F.col("mu.codigo"), "smallint").alias("municipio"),
            F.col("e.ddd_1"),
            F.col("e.telefone_1"),
            F.col("e.ddd_2"),
            F.col("e.telefone_2"),
            F.col("e.ddd_fax"),
            F.col("e.fax"),
            F.col("e.email"),
            mapear_fk(F.col("e.situacao_especial"), F.col("se.codigo"), "bigint").alias("situacao_especial"),
            F.col("e.data_situacao_especial"),
        )
    )


@dp.materialized_view(name=f"{silver_schema}.int_socios", table_properties={"quality": "intermediate"})
@dp.expect_all_or_fail({"sk_id_valido": "sk_id IS NOT NULL", "cnpj_basico_valido": "cnpj_basico IS NOT NULL"})
def int_socios():
    s = ler_silver_ativa("socios").alias("s")
    tp = spark.read.table(f"{silver_schema}.int_tipos_pessoas").alias("tp")
    q = spark.read.table(f"{silver_schema}.int_qualificacoes").alias("q")
    p = spark.read.table(f"{silver_schema}.int_paises").alias("p")
    qr = spark.read.table(f"{silver_schema}.int_qualificacoes").alias("qr")
    fe = spark.read.table(f"{silver_schema}.int_faixas_etarias_socios").alias("fe")

    return (
        s.join(tp, F.col("tp.codigo") == F.col("s.identificador"), "left")
        .join(q, F.col("q.codigo") == F.col("s.qualificacao"), "left")
        .join(p, F.col("p.codigo") == F.col("s.pais"), "left")
        .join(qr, F.col("qr.codigo") == F.col("s.qualificacao_representante"), "left")
        .join(fe, F.col("fe.codigo") == F.col("s.faixa_etaria_socio"), "left")
        .select(
            F.xxhash64("s.cnpj_basico", "s.cpf_cnpj", "s.nome_razao_social", "s.data_entrada_sociedade").alias("sk_id"),
            F.col("s.cnpj_basico"),
            mapear_fk(F.col("s.identificador"), F.col("tp.codigo"), "tinyint").alias("identificador"),
            F.col("s.nome_razao_social"),
            F.col("s.cpf_cnpj"),
            mapear_fk(F.col("s.qualificacao"), F.col("q.codigo"), "tinyint").alias("qualificacao"),
            F.col("s.data_entrada_sociedade"),
            mapear_fk(F.col("s.pais"), F.col("p.codigo"), "smallint").alias("pais"),
            F.col("s.representante_legal"),
            F.col("s.nome_do_representante"),
            mapear_fk(F.col("s.qualificacao_representante"), F.col("qr.codigo"), "tinyint").alias(
                "qualificacao_representante"
            ),
            mapear_fk(F.col("s.faixa_etaria_socio"), F.col("fe.codigo"), "tinyint").alias("faixa_etaria_socio"),
        )
    )


# ==============================================================================
# 4. PONTES DE CNAES
# ==============================================================================


@dp.materialized_view(name=f"{silver_schema}.int_cnaes_principais", table_properties={"quality": "intermediate"})
def int_cnaes_principais():
    e = spark.read.table(f"{silver_schema}.int_estabelecimentos").alias("e")
    c = spark.read.table(f"{silver_schema}.int_cnaes").alias("c")

    return e.join(c, F.col("c.codigo") == F.col("e.cnae_fiscal_principal"), "inner").select(
        F.col("e.sk_id").alias("sk_estabelecimento"),
        F.col("c.codigo").alias("fk_cnae"),
        F.lit("PRINCIPAL").alias("tipo_cnae"),
    )


@dp.materialized_view(name=f"{silver_schema}.int_cnaes_secundarios", table_properties={"quality": "intermediate"})
def int_cnaes_secundarios():
    cs = (
        spark.read.table(f"{silver_schema}.int_estabelecimentos")
        .filter(F.col("cnae_fiscal_secundaria").isNotNull())
        .select(
            F.col("sk_id").alias("sk_estabelecimento"),
            F.explode(F.array_distinct(F.split(F.col("cnae_fiscal_secundaria"), ","))).alias("fk_cnae"),
        )
        .alias("cs")
    )

    c = spark.read.table(f"{silver_schema}.int_cnaes").alias("c")
    cp = spark.read.table(f"{silver_schema}.int_cnaes_principais").alias("cp")

    return (
        cs.join(c, F.col("c.codigo") == F.col("cs.fk_cnae"), "inner")
        .join(
            cp,
            (F.col("cp.sk_estabelecimento") == F.col("cs.sk_estabelecimento"))
            & (F.col("cp.fk_cnae") == F.col("cs.fk_cnae")),
            "left_anti",
        )
        .select(
            F.col("cs.sk_estabelecimento"),
            F.col("cs.fk_cnae"),
            F.lit("SECUNDÁRIO").alias("tipo_cnae"),
        )
    )


# ==============================================================================
# 5. FÁBRICA DE DIMENSÕES DE TEMPO
# ==============================================================================

DIMENSOES_TEMPO = {
    "int_tempo_situacoes_especiais": {
        "tabela": f"{silver_schema}.int_estabelecimentos",
        "coluna": "data_situacao_especial",
    },
    "int_tempo_situacoes_cadastrais": {
        "tabela": f"{silver_schema}.int_estabelecimentos",
        "coluna": "data_situacao_cadastral",
    },
    "int_tempo_inicio_atividades": {
        "tabela": f"{silver_schema}.int_estabelecimentos",
        "coluna": "data_inicio_atividade",
    },
    "int_tempo_entrada_sociedade": {
        "tabela": f"{silver_schema}.int_socios",
        "coluna": "data_entrada_sociedade",
    },
}


def registrar_dimensao_tempo(nome_destino: str, cfg: dict) -> None:
    @dp.materialized_view(
        name=f"{silver_schema}.{nome_destino}",
        table_properties={"quality": "intermediate"},
    )
    def _dim_tempo():
        col_data = cfg["coluna"]
        limites = (
            spark.read.table(cfg["tabela"])
            .filter(F.col(col_data).isNotNull())
            .agg(F.min(col_data).alias("data_min"), F.max(col_data).alias("data_max"))
            .filter(F.col("data_min").isNotNull())
        )

        date_spine = limites.select(
            F.explode(F.sequence(F.col("data_min"), F.col("data_max"), F.expr("INTERVAL 1 DAY"))).alias(
                "data_referencia"
            )
        )

        mapa_meses = F.create_map(
            F.lit(1),
            F.lit("Janeiro"),
            F.lit(2),
            F.lit("Fevereiro"),
            F.lit(3),
            F.lit("Março"),
            F.lit(4),
            F.lit("Abril"),
            F.lit(5),
            F.lit("Maio"),
            F.lit(6),
            F.lit("Junho"),
            F.lit(7),
            F.lit("Julho"),
            F.lit(8),
            F.lit("Agosto"),
            F.lit(9),
            F.lit("Setembro"),
            F.lit(10),
            F.lit("Outubro"),
            F.lit(11),
            F.lit("Novembro"),
            F.lit(12),
            F.lit("Dezembro"),
        )

        mapa_dias_semana = F.create_map(
            F.lit(1),
            F.lit("Segunda-feira"),
            F.lit(2),
            F.lit("Terça-feira"),
            F.lit(3),
            F.lit("Quarta-feira"),
            F.lit(4),
            F.lit("Quinta-feira"),
            F.lit(5),
            F.lit("Sexta-feira"),
            F.lit(6),
            F.lit("Sábado"),
            F.lit(7),
            F.lit("Domingo"),
        )

        dim_tempo = date_spine.select(
            F.date_format("data_referencia", "yyyyMMdd").cast("int").alias("sk_id"),
            F.col("data_referencia"),
            F.year("data_referencia").cast("smallint").alias("ano"),
            F.month("data_referencia").cast("tinyint").alias("mes"),
            F.dayofmonth("data_referencia").cast("tinyint").alias("dia"),
            F.quarter("data_referencia").cast("tinyint").alias("trimestre"),
            F.when(F.month("data_referencia") <= 6, 1).otherwise(2).cast("tinyint").alias("semestre"),
            (F.weekday("data_referencia") + 1).cast("tinyint").alias("dia_semana_numero"),
            mapa_meses[F.month("data_referencia")].alias("nome_mes"),
            mapa_dias_semana[F.weekday("data_referencia") + 1].alias("nome_dia_semana"),
        )

        linha_nao_informado = spark.read.table(f"{silver_schema}._sentinel_tempo")

        return dim_tempo.unionByName(linha_nao_informado)


for nome_view, config in sorted(DIMENSOES_TEMPO.items()):
    registrar_dimensao_tempo(nome_view, config)
