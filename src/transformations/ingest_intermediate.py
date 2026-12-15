from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

silver_schema = spark.conf.get("SILVER_SCHEMA")


def ler_silver_ativa(tabela: str):
    """Lê apenas os registros ativos (sem data de fim) da camada Silver."""
    df = spark.read.table(f"{silver_schema}.{tabela}")
    return df.filter(F.col("__END_AT").isNull())


def tratar_chave_estrangeira(col_origem, col_lookup, tipo="tinyint"):
    """
    Padroniza chaves estrangeiras:
    -1 = Não Informado (veio nulo na origem)
    -2 = Não Identificado (não encontrou na tabela de domínio)
    """
    condicao = F.when(col_origem.isNull(), F.lit(-1)).when(col_lookup.isNull(), F.lit(-2)).otherwise(col_lookup)
    return condicao.cast(tipo)


def adicionar_sentinelas_padrao(df, tipo_codigo: str):
    """Adiciona as linhas -1 e -2 de código e descrição."""
    sentinelas = spark.read.table(f"{silver_schema}._sentinel_padrao")
    df_unido = df.unionByName(sentinelas)
    return df_unido.withColumn("codigo", F.col("codigo").cast(tipo_codigo))


# ==============================================================================
# 0. TABELAS DE SENTINELAS (-1 e -2)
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


# ==============================================================================
# 1. TABELAS DE DOMÍNIO SIMPLES
# ==============================================================================


@dp.materialized_view(
    name=f"{silver_schema}.int_situacoes_cadastrais_motivos", table_properties={"quality": "intermediate"}
)
def int_situacoes_cadastrais_motivos():
    df = ler_silver_ativa("motivos").select("codigo", "descricao")
    return adicionar_sentinelas_padrao(df, "smallint")


@dp.materialized_view(name=f"{silver_schema}.int_qualificacoes", table_properties={"quality": "intermediate"})
def int_qualificacoes():
    df = ler_silver_ativa("qualificacoes").select("codigo", "descricao")
    return adicionar_sentinelas_padrao(df, "tinyint")


@dp.materialized_view(name=f"{silver_schema}.int_paises", table_properties={"quality": "intermediate"})
def int_paises():
    df = ler_silver_ativa("paises").select("codigo", "descricao")
    return adicionar_sentinelas_padrao(df, "smallint")


@dp.materialized_view(name=f"{silver_schema}.int_municipios", table_properties={"quality": "intermediate"})
def int_municipios():
    df = ler_silver_ativa("municipios").select("codigo", "descricao")
    return adicionar_sentinelas_padrao(df, "smallint")


# ==============================================================================
# 2. TABELAS DE DOMÍNIO EXTRAÍDAS DE VALORES DISTINTOS
# ==============================================================================


@dp.materialized_view(name=f"{silver_schema}.int_situacoes_especiais", table_properties={"quality": "intermediate"})
def int_situacoes_especiais():
    df = (
        ler_silver_ativa("estabelecimentos")
        .filter(F.col("situacao_especial").isNotNull())
        .select("situacao_especial")
        .distinct()
        .withColumn("codigo", F.xxhash64("situacao_especial"))
        .withColumnRenamed("situacao_especial", "descricao")
    )
    return adicionar_sentinelas_padrao(df, "bigint")


@dp.materialized_view(name=f"{silver_schema}.int_entes_federativos", table_properties={"quality": "intermediate"})
def int_entes_federativos():
    df = (
        ler_silver_ativa("empresas")
        .filter(F.col("ente_federativo_responsavel").isNotNull())
        .select("ente_federativo_responsavel")
        .distinct()
        .withColumn("codigo", F.xxhash64("ente_federativo_responsavel"))
        .withColumnRenamed("ente_federativo_responsavel", "descricao")
    )
    return adicionar_sentinelas_padrao(df, "bigint")


@dp.materialized_view(name=f"{silver_schema}.int_cidades_exterior", table_properties={"quality": "intermediate"})
def int_cidades_exterior():
    df = (
        ler_silver_ativa("estabelecimentos")
        .filter(F.col("cidade_exterior").isNotNull())
        .select("cidade_exterior")
        .distinct()
        .withColumn("codigo", F.xxhash64("cidade_exterior"))
        .withColumnRenamed("cidade_exterior", "descricao")
    )
    return adicionar_sentinelas_padrao(df, "bigint")


# ==============================================================================
# 3. DOMÍNIOS COM REGRAS DE NEGÓCIO ESPECÍFICAS
# ==============================================================================


@dp.materialized_view(name=f"{silver_schema}.int_ufs", table_properties={"quality": "intermediate"})
def int_ufs():
    ufs_distintas = ler_silver_ativa("estabelecimentos").filter(F.col("uf").isNotNull()).select("uf").distinct()

    nome_estado = (
        F.when(F.col("uf") == "AC", "Acre")
        .when(F.col("uf") == "AL", "Alagoas")
        .when(F.col("uf") == "AP", "Amapá")
        .when(F.col("uf") == "AM", "Amazonas")
        .when(F.col("uf") == "BA", "Bahia")
        .when(F.col("uf") == "CE", "Ceará")
        .when(F.col("uf") == "DF", "Distrito Federal")
        .when(F.col("uf") == "ES", "Espírito Santo")
        .when(F.col("uf") == "GO", "Goiás")
        .when(F.col("uf") == "MA", "Maranhão")
        .when(F.col("uf") == "MT", "Mato Grosso")
        .when(F.col("uf") == "MS", "Mato Grosso do Sul")
        .when(F.col("uf") == "MG", "Minas Gerais")
        .when(F.col("uf") == "PA", "Pará")
        .when(F.col("uf") == "PB", "Paraíba")
        .when(F.col("uf") == "PR", "Paraná")
        .when(F.col("uf") == "PE", "Pernambuco")
        .when(F.col("uf") == "PI", "Piauí")
        .when(F.col("uf") == "RJ", "Rio de Janeiro")
        .when(F.col("uf") == "RN", "Rio Grande do Norte")
        .when(F.col("uf") == "RS", "Rio Grande do Sul")
        .when(F.col("uf") == "RO", "Rondônia")
        .when(F.col("uf") == "RR", "Roraima")
        .when(F.col("uf") == "SC", "Santa Catarina")
        .when(F.col("uf") == "SP", "São Paulo")
        .when(F.col("uf") == "SE", "Sergipe")
        .when(F.col("uf") == "TO", "Tocantins")
        .when(F.col("uf") == "EX", "Exterior")
    )

    regiao_estado = (
        F.when(F.col("uf").isin("AC", "AP", "AM", "PA", "RO", "RR", "TO"), "NORTE")
        .when(F.col("uf").isin("AL", "BA", "CE", "MA", "PB", "PE", "PI", "RN", "SE"), "NORDESTE")
        .when(F.col("uf").isin("DF", "GO", "MT", "MS"), "CENTRO-OESTE")
        .when(F.col("uf").isin("ES", "MG", "RJ", "SP"), "SUDESTE")
        .when(F.col("uf").isin("PR", "RS", "SC"), "SUL")
        .when(F.col("uf") == "EX", "EXTERIOR")
    )

    df_ufs = ufs_distintas.select(
        F.xxhash64("uf").alias("codigo"),
        F.col("uf").alias("sigla"),
        nome_estado.alias("descricao"),
        regiao_estado.alias("regiao"),
    )

    sentinelas = spark.read.table(f"{silver_schema}._sentinel_ufs")
    return df_ufs.unionByName(sentinelas).withColumn("codigo", F.col("codigo").cast("bigint"))


@dp.materialized_view(name=f"{silver_schema}.int_tipos_pessoas", table_properties={"quality": "intermediate"})
def int_tipos_pessoas():
    descricao = (
        F.when(F.col("identificador") == 1, "PESSOA FÍSICA")
        .when(F.col("identificador") == 2, "PESSOA JURÍDICA")
        .when(F.col("identificador") == 3, "ESTRANGEIRO")
    )
    df = (
        ler_silver_ativa("socios")
        .filter(F.col("identificador").isNotNull())
        .select(F.col("identificador").alias("codigo"), descricao.alias("descricao"))
        .distinct()
    )
    return adicionar_sentinelas_padrao(df, "tinyint")


@dp.materialized_view(name=f"{silver_schema}.int_tipos_estabelecimentos", table_properties={"quality": "intermediate"})
def int_tipos_estabelecimentos():
    descricao = F.when(F.col("identificador_matriz_filial") == 1, "MATRIZ").when(
        F.col("identificador_matriz_filial") == 2, "FILIAL"
    )
    df = (
        ler_silver_ativa("estabelecimentos")
        .filter(F.col("identificador_matriz_filial").isNotNull())
        .select(F.col("identificador_matriz_filial").alias("codigo"), descricao.alias("descricao"))
        .distinct()
    )
    return adicionar_sentinelas_padrao(df, "tinyint")


@dp.materialized_view(name=f"{silver_schema}.int_situacoes_cadastrais", table_properties={"quality": "intermediate"})
def int_situacoes_cadastrais():
    descricao = (
        F.when(F.col("situacao_cadastral") == 1, "NULA")
        .when(F.col("situacao_cadastral") == 2, "ATIVA")
        .when(F.col("situacao_cadastral") == 3, "SUSPENSA")
        .when(F.col("situacao_cadastral") == 4, "INAPTA")
        .when(F.col("situacao_cadastral") == 8, "BAIXADA")
    )
    df = (
        ler_silver_ativa("estabelecimentos")
        .filter(F.col("situacao_cadastral").isNotNull())
        .select(F.col("situacao_cadastral").alias("codigo"), descricao.alias("descricao"))
        .distinct()
    )
    return adicionar_sentinelas_padrao(df, "tinyint")


@dp.materialized_view(name=f"{silver_schema}.int_portes_empresas", table_properties={"quality": "intermediate"})
def int_portes_empresas():
    sigla = (
        F.when(F.col("porte_empresa") == 1, "ME")
        .when(F.col("porte_empresa") == 3, "EPP")
        .when(F.col("porte_empresa") == 5, "DEMAIS")
    )
    descricao = (
        F.when(F.col("porte_empresa") == 1, "MICRO EMPRESA")
        .when(F.col("porte_empresa") == 3, "EMPRESA DE PEQUENO PORTE")
        .when(F.col("porte_empresa") == 5, "DEMAIS")
    )
    df = (
        ler_silver_ativa("empresas")
        .filter(F.col("porte_empresa").isNotNull())
        .select(
            F.col("porte_empresa").alias("codigo"),
            sigla.alias("sigla"),
            descricao.alias("descricao"),
        )
        .distinct()
    )
    sentinelas = spark.read.table(f"{silver_schema}._sentinel_sigla")
    return df.unionByName(sentinelas).withColumn("codigo", F.col("codigo").cast("tinyint"))


@dp.materialized_view(name=f"{silver_schema}.int_faixas_etarias_socios", table_properties={"quality": "intermediate"})
def int_faixas_etarias_socios():
    descricao = (
        F.when(F.col("faixa_etaria_socio") == 0, "não se aplica")
        .when(F.col("faixa_etaria_socio") == 1, "0 a 12 anos")
        .when(F.col("faixa_etaria_socio") == 2, "13 a 20 anos")
        .when(F.col("faixa_etaria_socio") == 3, "21 a 30 anos")
        .when(F.col("faixa_etaria_socio") == 4, "31 a 40 anos")
        .when(F.col("faixa_etaria_socio") == 5, "41 a 50 anos")
        .when(F.col("faixa_etaria_socio") == 6, "51 a 60 anos")
        .when(F.col("faixa_etaria_socio") == 7, "61 a 70 anos")
        .when(F.col("faixa_etaria_socio") == 8, "71 a 80 anos")
        .when(F.col("faixa_etaria_socio") == 9, "maiores de 80 anos")
    )
    df = (
        ler_silver_ativa("socios")
        .filter(F.col("faixa_etaria_socio").isNotNull())
        .select(F.col("faixa_etaria_socio").alias("codigo"), descricao.alias("descricao"))
        .distinct()
    )
    sentinelas = spark.read.table(f"{silver_schema}._sentinel_padrao").withColumn(
        "descricao", F.lower(F.col("descricao"))
    )
    return df.unionByName(sentinelas).withColumn("codigo", F.col("codigo").cast("tinyint"))


@dp.materialized_view(name=f"{silver_schema}.int_naturezas", table_properties={"quality": "intermediate"})
def int_naturezas():
    cod_str = F.col("codigo").cast("string")
    df = ler_silver_ativa("naturezas").select(
        F.col("codigo"),
        F.concat(F.substring(cod_str, 1, 3), F.lit("-"), F.substring(cod_str, 4, 1)).alias("codigo_formatado"),
        F.col("descricao"),
    )
    sentinelas = spark.read.table(f"{silver_schema}._sentinel_formatado").select(
        F.col("codigo").cast("smallint").alias("codigo"),
        F.col("descricao").alias("codigo_formatado"),
        F.col("descricao"),
    )
    return df.unionByName(sentinelas)


@dp.materialized_view(name=f"{silver_schema}.int_cnaes", table_properties={"quality": "intermediate"})
def int_cnaes():
    cod_str = F.col("codigo").cast("string")
    codigo_formatado = F.when(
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
    ).otherwise(cod_str)

    df = ler_silver_ativa("cnaes").select(
        cod_str.alias("codigo"),
        codigo_formatado.alias("codigo_formatado"),
        F.col("descricao"),
    )
    sentinelas = spark.read.table(f"{silver_schema}._sentinel_formatado")
    return df.unionByName(sentinelas)


# ==============================================================================
# 4. ENTIDADES PRINCIPAIS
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
    # 1. Conta quantas colunas preenchidas cada linha tem para escolher o registro mais completo
    df_empresas = ler_silver_ativa("empresas").filter(F.col("cnpj_basico").isNotNull())
    df_empresas = df_empresas.withColumn(
        "qtd_preenchidos",
        F.when(F.col("razao_social").isNotNull(), 1).otherwise(0)
        + F.when(F.col("natureza_juridica").isNotNull(), 1).otherwise(0)
        + F.when(F.col("qualificacao_responsavel").isNotNull(), 1).otherwise(0)
        + F.when(F.col("capital_social").isNotNull(), 1).otherwise(0)
        + F.when(F.col("porte_empresa").isNotNull(), 1).otherwise(0)
        + F.when(F.col("ente_federativo_responsavel").isNotNull(), 1).otherwise(0),
    )

    # 2. Remove duplicidades de cnpj_basico mantendo a linha mais completa
    janela = Window.partitionBy("cnpj_basico").orderBy(
        F.col("qtd_preenchidos").desc(),
        F.col("razao_social").desc_nulls_last(),
    )
    em = (
        df_empresas.withColumn("linha", F.row_number().over(janela))
        .filter(F.col("linha") == 1)
        .drop("linha", "qtd_preenchidos")
        .alias("em")
    )

    # 3. Faz o cruzamento com as tabelas de domínio
    nj = spark.read.table(f"{silver_schema}.int_naturezas").alias("nj")
    q = spark.read.table(f"{silver_schema}.int_qualificacoes").alias("q")
    pe = spark.read.table(f"{silver_schema}.int_portes_empresas").alias("pe")
    ef = spark.read.table(f"{silver_schema}.int_entes_federativos").alias("ef")

    df_cruzado = (
        em.join(nj, F.col("nj.codigo") == F.col("em.natureza_juridica"), "left")
        .join(q, F.col("q.codigo") == F.col("em.qualificacao_responsavel"), "left")
        .join(pe, F.col("pe.codigo") == F.col("em.porte_empresa"), "left")
        .join(ef, F.col("ef.descricao") == F.col("em.ente_federativo_responsavel"), "left")
    )

    return df_cruzado.select(
        F.col("em.cnpj_basico"),
        F.col("em.razao_social"),
        tratar_chave_estrangeira(F.col("em.natureza_juridica"), F.col("nj.codigo"), "smallint").alias(
            "natureza_juridica"
        ),
        tratar_chave_estrangeira(F.col("em.qualificacao_responsavel"), F.col("q.codigo"), "tinyint").alias(
            "qualificacao_responsavel"
        ),
        F.col("em.capital_social"),
        tratar_chave_estrangeira(F.col("em.porte_empresa"), F.col("pe.codigo"), "tinyint").alias("porte_empresa"),
        tratar_chave_estrangeira(F.col("em.ente_federativo_responsavel"), F.col("ef.codigo"), "bigint").alias(
            "ente_federativo_responsavel"
        ),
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

    df_cruzado = (
        e.join(te, F.col("te.codigo") == F.col("e.identificador_matriz_filial"), "left")
        .join(sc, F.col("sc.codigo") == F.col("e.situacao_cadastral"), "left")
        .join(scm, F.col("scm.codigo") == F.col("e.motivo_situacao_cadastral"), "left")
        .join(me, F.col("me.descricao") == F.col("e.cidade_exterior"), "left")
        .join(p, F.col("p.codigo") == F.col("e.pais"), "left")
        .join(c, F.col("c.codigo") == F.col("e.cnae_fiscal_principal"), "left")
        .join(u, F.col("u.sigla") == F.col("e.uf"), "left")
        .join(mu, F.col("mu.codigo") == F.col("e.municipio"), "left")
        .join(se, F.col("se.descricao") == F.col("e.situacao_especial"), "left")
    )

    # Regra de negócio para País: se o país veio vazio mas o município não é Exterior (9707), assume Brasil (105)
    regra_pais = (
        F.when(F.col("p.codigo").isNotNull(), F.col("e.pais").cast("smallint"))
        .when(F.col("p.codigo").isNull() & (F.col("mu.codigo") != 9707), F.lit(105).cast("smallint"))
        .when(F.col("p.codigo").isNull() & (F.col("mu.codigo") == 9707), F.lit(-2).cast("smallint"))
        .otherwise(F.lit(-1).cast("smallint"))
    )

    regra_cnae_principal = (
        F.when(F.col("e.cnae_fiscal_principal").isNull(), F.lit("-1"))
        .when(F.col("c.codigo").isNull(), F.lit("-2"))
        .otherwise(F.col("c.codigo"))
    )

    return df_cruzado.select(
        F.xxhash64("e.cnpj_basico", "e.cnpj_ordem", "e.cnpj_dv").alias("sk_id"),
        F.col("e.cnpj_basico"),
        F.col("e.cnpj_ordem"),
        F.col("e.cnpj_dv"),
        tratar_chave_estrangeira(F.col("e.identificador_matriz_filial"), F.col("te.codigo"), "tinyint").alias(
            "identificador_matriz_filial"
        ),
        F.col("e.nome_fantasia"),
        tratar_chave_estrangeira(F.col("e.situacao_cadastral"), F.col("sc.codigo"), "tinyint").alias(
            "situacao_cadastral"
        ),
        F.col("e.data_situacao_cadastral"),
        tratar_chave_estrangeira(F.col("e.motivo_situacao_cadastral"), F.col("scm.codigo"), "tinyint").alias(
            "motivo_situacao_cadastral"
        ),
        tratar_chave_estrangeira(F.col("e.cidade_exterior"), F.col("me.codigo"), "bigint").alias("cidade_exterior"),
        regra_pais.alias("pais"),
        F.col("e.data_inicio_atividade"),
        regra_cnae_principal.alias("cnae_fiscal_principal"),
        F.col("e.cnae_fiscal_secundaria"),
        F.col("e.tipo_logradouro"),
        F.col("e.logradouro"),
        F.col("e.numero"),
        F.col("e.complemento"),
        F.col("e.bairro"),
        F.col("e.cep"),
        tratar_chave_estrangeira(F.col("e.uf"), F.col("u.codigo"), "bigint").alias("uf"),
        tratar_chave_estrangeira(F.col("e.municipio"), F.col("mu.codigo"), "smallint").alias("municipio"),
        F.col("e.ddd_1"),
        F.col("e.telefone_1"),
        F.col("e.ddd_2"),
        F.col("e.telefone_2"),
        F.col("e.ddd_fax"),
        F.col("e.fax"),
        F.col("e.email"),
        tratar_chave_estrangeira(F.col("e.situacao_especial"), F.col("se.codigo"), "bigint").alias("situacao_especial"),
        F.col("e.data_situacao_especial"),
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

    df_cruzado = (
        s.join(tp, F.col("tp.codigo") == F.col("s.identificador"), "left")
        .join(q, F.col("q.codigo") == F.col("s.qualificacao"), "left")
        .join(p, F.col("p.codigo") == F.col("s.pais"), "left")
        .join(qr, F.col("qr.codigo") == F.col("s.qualificacao_representante"), "left")
        .join(fe, F.col("fe.codigo") == F.col("s.faixa_etaria_socio"), "left")
    )

    return df_cruzado.select(
        F.xxhash64("s.cnpj_basico", "s.cpf_cnpj", "s.nome_razao_social", "s.data_entrada_sociedade").alias("sk_id"),
        F.col("s.cnpj_basico"),
        tratar_chave_estrangeira(F.col("s.identificador"), F.col("tp.codigo"), "tinyint").alias("identificador"),
        F.col("s.nome_razao_social"),
        F.col("s.cpf_cnpj"),
        tratar_chave_estrangeira(F.col("s.qualificacao"), F.col("q.codigo"), "tinyint").alias("qualificacao"),
        F.col("s.data_entrada_sociedade"),
        tratar_chave_estrangeira(F.col("s.pais"), F.col("p.codigo"), "smallint").alias("pais"),
        F.col("s.representante_legal"),
        F.col("s.nome_do_representante"),
        tratar_chave_estrangeira(F.col("s.qualificacao_representante"), F.col("qr.codigo"), "tinyint").alias(
            "qualificacao_representante"
        ),
        tratar_chave_estrangeira(F.col("s.faixa_etaria_socio"), F.col("fe.codigo"), "tinyint").alias(
            "faixa_etaria_socio"
        ),
    )


# ==============================================================================
# 5. PONTES DE CNAES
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
    # 1. Quebra a lista separada por vírgulas em uma linha para cada CNAE
    df_explodido = (
        spark.read.table(f"{silver_schema}.int_estabelecimentos")
        .filter(F.col("cnae_fiscal_secundaria").isNotNull())
        .select(
            F.col("sk_id").alias("sk_estabelecimento"),
            F.explode(F.split(F.col("cnae_fiscal_secundaria"), ",")).alias("fk_cnae"),
        )
        .withColumn("fk_cnae", F.trim(F.col("fk_cnae")))
        .distinct()
        .alias("cs")
    )

    # 2. Mantém apenas CNAEs válidos que não sejam o principal do mesmo estabelecimento
    c = spark.read.table(f"{silver_schema}.int_cnaes").alias("c")
    cp = spark.read.table(f"{silver_schema}.int_cnaes_principais").alias("cp")

    return (
        df_explodido.join(c, F.col("c.codigo") == F.col("cs.fk_cnae"), "inner")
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
# 6. DIMENSÕES DE TEMPO
# ==============================================================================


def montar_dimensao_tempo(tabela_origem: str, coluna_data: str):
    """Função auxiliar simples que gera uma tabela calendário a partir da menor e maior data."""
    limites = (
        spark.read.table(tabela_origem)
        .filter(F.col(coluna_data).isNotNull())
        .agg(F.min(coluna_data).alias("data_min"), F.max(coluna_data).alias("data_max"))
        .filter(F.col("data_min").isNotNull())
    )

    calendario = limites.select(
        F.explode(F.sequence(F.col("data_min"), F.col("data_max"), F.expr("INTERVAL 1 DAY"))).alias("data_referencia")
    )

    mes_num = F.month("data_referencia")
    dia_semana_num = F.weekday("data_referencia") + 1

    nome_mes = (
        F.when(mes_num == 1, "Janeiro")
        .when(mes_num == 2, "Fevereiro")
        .when(mes_num == 3, "Março")
        .when(mes_num == 4, "Abril")
        .when(mes_num == 5, "Maio")
        .when(mes_num == 6, "Junho")
        .when(mes_num == 7, "Julho")
        .when(mes_num == 8, "Agosto")
        .when(mes_num == 9, "Setembro")
        .when(mes_num == 10, "Outubro")
        .when(mes_num == 11, "Novembro")
        .when(mes_num == 12, "Dezembro")
    )

    nome_dia = (
        F.when(dia_semana_num == 1, "Segunda-feira")
        .when(dia_semana_num == 2, "Terça-feira")
        .when(dia_semana_num == 3, "Quarta-feira")
        .when(dia_semana_num == 4, "Quinta-feira")
        .when(dia_semana_num == 5, "Sexta-feira")
        .when(dia_semana_num == 6, "Sábado")
        .when(dia_semana_num == 7, "Domingo")
    )

    dim_tempo = calendario.select(
        F.date_format("data_referencia", "yyyyMMdd").cast("int").alias("sk_id"),
        F.col("data_referencia"),
        F.year("data_referencia").cast("smallint").alias("ano"),
        mes_num.cast("tinyint").alias("mes"),
        F.dayofmonth("data_referencia").cast("tinyint").alias("dia"),
        F.quarter("data_referencia").cast("tinyint").alias("trimestre"),
        F.when(mes_num <= 6, 1).otherwise(2).cast("tinyint").alias("semestre"),
        dia_semana_num.cast("tinyint").alias("dia_semana_numero"),
        nome_mes.alias("nome_mes"),
        nome_dia.alias("nome_dia_semana"),
    )

    sentinelas = spark.read.table(f"{silver_schema}._sentinel_tempo")
    return dim_tempo.unionByName(sentinelas)


@dp.materialized_view(
    name=f"{silver_schema}.int_tempo_situacoes_especiais", table_properties={"quality": "intermediate"}
)
def int_tempo_situacoes_especiais():
    return montar_dimensao_tempo(f"{silver_schema}.int_estabelecimentos", "data_situacao_especial")


@dp.materialized_view(
    name=f"{silver_schema}.int_tempo_situacoes_cadastrais", table_properties={"quality": "intermediate"}
)
def int_tempo_situacoes_cadastrais():
    return montar_dimensao_tempo(f"{silver_schema}.int_estabelecimentos", "data_situacao_cadastral")


@dp.materialized_view(name=f"{silver_schema}.int_tempo_inicio_atividades", table_properties={"quality": "intermediate"})
def int_tempo_inicio_atividades():
    return montar_dimensao_tempo(f"{silver_schema}.int_estabelecimentos", "data_inicio_atividade")


@dp.materialized_view(name=f"{silver_schema}.int_tempo_entrada_sociedade", table_properties={"quality": "intermediate"})
def int_tempo_entrada_sociedade():
    return montar_dimensao_tempo(f"{silver_schema}.int_socios", "data_entrada_sociedade")
