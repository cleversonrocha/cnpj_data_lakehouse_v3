from pyspark import pipelines as dp
from pyspark.sql import functions as F

silver_schema = spark.conf.get("SILVER_SCHEMA")
gold_schema = spark.conf.get("GOLD_SCHEMA")


def formatar_telefone(col_ddd: str, col_num: str):
    """Formata DDD e número de telefone no padrão (XX) XXXXX-XXXX ou (XX) XXXX-XXXX."""
    limpo = F.regexp_replace(F.col(col_num), r"\D", "")
    formatado = (
        F.when(F.length(limpo) == 9, F.regexp_replace(limpo, r"^(\d{5})(\d{4})$", r"$1-$2"))
        .when(F.length(limpo) == 8, F.regexp_replace(limpo, r"^(\d{4})(\d{4})$", r"$1-$2"))
        .otherwise(F.col(col_num))
    )
    return F.when(F.col(col_ddd).isNull() | F.col(col_num).isNull(), F.lit(None)).otherwise(
        F.concat(F.lit("("), F.col(col_ddd), F.lit(") "), formatado)
    )


# ==============================================================================
# 1. FÁBRICA DE DIMENSÕES DE TEMPO (DRY)
# ==============================================================================

DIMENSOES_TEMPO_GOLD = {
    "dim_tempo_inicio_atividades": "int_tempo_inicio_atividades",
    "dim_tempo_situacoes_cadastrais": "int_tempo_situacoes_cadastrais",
    "dim_tempo_situacoes_especiais": "int_tempo_situacoes_especiais",
}


def registrar_dimensao_tempo_gold(nome_gold: str, tabela_int: str) -> None:
    @dp.materialized_view(
        name=f"{gold_schema}.{nome_gold}",
        table_properties={"quality": "gold"},
    )
    def _dim_tempo():
        return spark.read.table(f"{silver_schema}.{tabela_int}").select(
            "sk_id",
            "data_referencia",
            "ano",
            "mes",
            "nome_mes",
        )


for nome_destino, tabela_origem in sorted(DIMENSOES_TEMPO_GOLD.items()):
    registrar_dimensao_tempo_gold(nome_destino, tabela_origem)


# ==============================================================================
# 2. DIMENSÕES ANALÍTICAS
# ==============================================================================


@dp.materialized_view(name=f"{gold_schema}.dim_cnaes", table_properties={"quality": "gold"})
def dim_cnaes():
    df = spark.read.table(f"{silver_schema}.int_cnaes")
    return df.select(
        F.xxhash64("codigo").alias("sk_id"),
        "codigo",
        "codigo_formatado",
        "descricao",
    )


@dp.materialized_view(name=f"{gold_schema}.dim_naturezas_juridicas", table_properties={"quality": "gold"})
def dim_naturezas_juridicas():
    df = spark.read.table(f"{silver_schema}.int_naturezas")
    return df.select(
        F.xxhash64("codigo").alias("sk_id"),
        "codigo",
        "codigo_formatado",
        "descricao",
    )


@dp.materialized_view(name=f"{gold_schema}.dim_localidades", table_properties={"quality": "gold"})
def dim_localidades():
    localidades = (
        spark.read.table(f"{silver_schema}.int_estabelecimentos")
        .select("municipio", "cidade_exterior", "uf", "pais")
        .distinct()
        .withColumn(
            "sk_id",
            F.xxhash64("municipio", "cidade_exterior", "uf", "pais"),
        )
        .alias("l")
    )

    m = spark.read.table(f"{silver_schema}.int_municipios").alias("m")
    ce = spark.read.table(f"{silver_schema}.int_cidades_exterior").alias("ce")
    u = spark.read.table(f"{silver_schema}.int_ufs").alias("u")
    p = spark.read.table(f"{silver_schema}.int_paises").alias("p")

    return (
        localidades.join(m, F.col("m.codigo") == F.col("l.municipio"), "inner")
        .join(ce, F.col("ce.codigo") == F.col("l.cidade_exterior"), "inner")
        .join(u, F.col("u.codigo") == F.col("l.uf"), "inner")
        .join(p, F.col("p.codigo") == F.col("l.pais"), "inner")
        .select(
            F.col("l.sk_id"),
            F.col("m.codigo").alias("codigo_municipio"),
            F.col("m.descricao").alias("municipio"),
            F.col("ce.codigo").alias("codigo_cidade_exterior"),
            F.col("ce.descricao").alias("cidade_exterior"),
            F.col("u.codigo").alias("codigo_uf"),
            F.col("u.sigla").alias("uf"),
            F.col("u.regiao").alias("regiao"),
            F.col("p.codigo").alias("codigo_pais"),
            F.col("p.descricao").alias("pais"),
        )
    )


@dp.materialized_view(name=f"{gold_schema}.dim_situacoes", table_properties={"quality": "gold"})
def dim_situacoes():
    situacoes = (
        spark.read.table(f"{silver_schema}.int_estabelecimentos")
        .select(
            "identificador_matriz_filial",
            "situacao_cadastral",
            "motivo_situacao_cadastral",
            "situacao_especial",
        )
        .distinct()
        .alias("e")
    )

    te = spark.read.table(f"{silver_schema}.int_tipos_estabelecimentos").alias("te")
    sc = spark.read.table(f"{silver_schema}.int_situacoes_cadastrais").alias("sc")
    scm = spark.read.table(f"{silver_schema}.int_situacoes_cadastrais_motivos").alias("scm")
    se = spark.read.table(f"{silver_schema}.int_situacoes_especiais").alias("se")

    return (
        situacoes.join(te, F.col("te.codigo") == F.col("e.identificador_matriz_filial"), "inner")
        .join(sc, F.col("sc.codigo") == F.col("e.situacao_cadastral"), "inner")
        .join(scm, F.col("scm.codigo") == F.col("e.motivo_situacao_cadastral"), "inner")
        .join(se, F.col("se.codigo") == F.col("e.situacao_especial"), "inner")
        .select(
            F.xxhash64(
                "e.identificador_matriz_filial",
                "e.situacao_cadastral",
                "e.motivo_situacao_cadastral",
                "e.situacao_especial",
            ).alias("sk_id"),
            F.col("te.codigo").alias("codigo_identificador_matriz_filial"),
            F.col("te.descricao").alias("identificador_matriz_filial"),
            F.col("sc.codigo").alias("codigo_situacao_cadastral"),
            F.col("sc.descricao").alias("situacao_cadastral"),
            F.col("scm.codigo").alias("codigo_motivo_situacao_cadastral"),
            F.col("scm.descricao").alias("motivo_situacao_cadastral"),
            F.col("se.codigo").alias("codigo_situacao_especial"),
            F.col("se.descricao").alias("situacao_especial"),
        )
    )


@dp.materialized_view(name=f"{gold_schema}.dim_socios", table_properties={"quality": "gold"})
def dim_socios():
    s = spark.read.table(f"{silver_schema}.int_socios").alias("s")
    tp = spark.read.table(f"{silver_schema}.int_tipos_pessoas").alias("tp")
    q = spark.read.table(f"{silver_schema}.int_qualificacoes").alias("q")
    p = spark.read.table(f"{silver_schema}.int_paises").alias("p")
    qr = spark.read.table(f"{silver_schema}.int_qualificacoes").alias("qr")
    fe = spark.read.table(f"{silver_schema}.int_faixas_etarias_socios").alias("fe")

    return (
        s.join(tp, F.col("tp.codigo") == F.col("s.identificador"), "inner")
        .join(q, F.col("q.codigo") == F.col("s.qualificacao"), "inner")
        .join(p, F.col("p.codigo") == F.col("s.pais"), "inner")
        .join(qr, F.col("qr.codigo") == F.col("s.qualificacao_representante"), "inner")
        .join(fe, F.col("fe.codigo") == F.col("s.faixa_etaria_socio"), "inner")
        .select(
            F.col("s.sk_id"),
            F.col("s.cnpj_basico"),
            F.col("s.identificador"),
            F.col("tp.descricao").alias("tipo_pessoa"),
            F.col("s.nome_razao_social"),
            F.col("s.cpf_cnpj"),
            F.col("s.qualificacao"),
            F.col("q.descricao").alias("descricao_qualificacao"),
            F.col("s.data_entrada_sociedade"),
            F.col("s.pais"),
            F.col("p.descricao").alias("descricao_pais"),
            F.col("s.representante_legal"),
            F.col("s.nome_do_representante"),
            F.col("s.qualificacao_representante"),
            F.col("qr.descricao").alias("descricao_qualificacao_representante"),
            F.col("s.faixa_etaria_socio"),
            F.col("fe.descricao").alias("descricao_faixa_etaria_socio"),
        )
    )


@dp.materialized_view(name=f"{gold_schema}.dim_cadastro", table_properties={"quality": "gold"})
@dp.expect_all_or_fail(
    {
        "sk_id_valido": "sk_id IS NOT NULL",
        "cnpj_completo_valido": "cnpj_completo IS NOT NULL",
    }
)
def dim_cadastro():
    e = spark.read.table(f"{silver_schema}.int_estabelecimentos").alias("e")
    te = spark.read.table(f"{silver_schema}.int_tipos_estabelecimentos").alias("te")
    sc = spark.read.table(f"{silver_schema}.int_situacoes_cadastrais").alias("sc")
    scm = spark.read.table(f"{silver_schema}.int_situacoes_cadastrais_motivos").alias("scm")
    ce = spark.read.table(f"{silver_schema}.int_cidades_exterior").alias("ce")
    p = spark.read.table(f"{silver_schema}.int_paises").alias("p")
    u = spark.read.table(f"{silver_schema}.int_ufs").alias("u")
    mu = spark.read.table(f"{silver_schema}.int_municipios").alias("mu")
    se = spark.read.table(f"{silver_schema}.int_situacoes_especiais").alias("se")
    em = spark.read.table(f"{silver_schema}.int_empresas").alias("em")
    nj = spark.read.table(f"{silver_schema}.int_naturezas").alias("nj")
    pe = spark.read.table(f"{silver_schema}.int_portes_empresas").alias("pe")
    ef = spark.read.table(f"{silver_schema}.int_entes_federativos").alias("ef")
    s = spark.read.table(f"{silver_schema}.int_simples").alias("s")

    cnpj_formatado = F.concat(
        F.substring("e.cnpj_basico", 1, 2),
        F.lit("."),
        F.substring("e.cnpj_basico", 3, 3),
        F.lit("."),
        F.substring("e.cnpj_basico", 6, 3),
        F.lit("/"),
        F.col("e.cnpj_ordem"),
        F.lit("-"),
        F.col("e.cnpj_dv"),
    )

    cep_formatado = F.when(F.col("e.cep").isNull(), F.col("e.cep")).otherwise(
        F.concat(F.substring("e.cep", 1, 5), F.lit("-"), F.substring("e.cep", 6, 3))
    )

    return (
        e.join(te, F.col("te.codigo") == F.col("e.identificador_matriz_filial"), "inner")
        .join(sc, F.col("sc.codigo") == F.col("e.situacao_cadastral"), "inner")
        .join(scm, F.col("scm.codigo") == F.col("e.motivo_situacao_cadastral"), "inner")
        .join(ce, F.col("ce.codigo") == F.col("e.cidade_exterior"), "inner")
        .join(p, F.col("p.codigo") == F.col("e.pais"), "inner")
        .join(u, F.col("u.codigo") == F.col("e.uf"), "inner")
        .join(mu, F.col("mu.codigo") == F.col("e.municipio"), "inner")
        .join(se, F.col("se.codigo") == F.col("e.situacao_especial"), "inner")
        .join(em, F.col("em.cnpj_basico") == F.col("e.cnpj_basico"), "inner")
        .join(nj, F.col("nj.codigo") == F.col("em.natureza_juridica"), "inner")
        .join(pe, F.col("pe.codigo") == F.col("em.porte_empresa"), "inner")
        .join(ef, F.col("ef.codigo") == F.col("em.ente_federativo_responsavel"), "inner")
        .join(s, F.col("s.cnpj_basico") == F.col("e.cnpj_basico"), "left")
        .select(
            F.col("e.sk_id"),
            cnpj_formatado.alias("cnpj_completo"),
            F.col("te.descricao").alias("identificador_matriz_filial"),
            F.col("e.data_inicio_atividade").alias("data_abertura"),
            F.col("em.razao_social"),
            F.col("e.nome_fantasia"),
            F.col("pe.codigo").alias("codigo_porte_empresa"),
            F.col("pe.descricao").alias("porte_empresa"),
            F.col("em.capital_social"),
            F.col("nj.codigo").alias("codigo_natureza_juridica"),
            F.concat(F.col("nj.codigo_formatado"), F.lit(" - "), F.col("nj.descricao")).alias("natureza_juridica"),
            F.concat(F.col("e.tipo_logradouro"), F.lit(" "), F.col("e.logradouro")).alias("logradouro"),
            F.col("e.numero"),
            F.col("e.complemento"),
            cep_formatado.alias("cep"),
            F.col("e.bairro"),
            F.col("mu.descricao").alias("municipio"),
            F.col("u.sigla").alias("uf"),
            F.col("u.regiao"),
            F.col("p.descricao").alias("pais"),
            F.col("ce.descricao").alias("cidade_exterior"),
            F.col("e.email"),
            formatar_telefone("e.ddd_1", "e.telefone_1").alias("telefone_1"),
            formatar_telefone("e.ddd_2", "e.telefone_2").alias("telefone_2"),
            formatar_telefone("e.ddd_fax", "e.fax").alias("fax"),
            F.col("ef.descricao").alias("ente_federativo_responsavel"),
            F.col("sc.descricao").alias("situacao_cadastral"),
            F.col("scm.descricao").alias("motivo_situacao_cadastral"),
            F.col("e.data_situacao_cadastral"),
            F.col("se.descricao").alias("situacao_especial"),
            F.col("e.data_situacao_especial"),
            F.col("s.opcao_simples"),
            F.col("s.opcao_mei"),
            F.current_timestamp().alias("data_processamento"),
        )
    )


# ==============================================================================
# 3. TABELAS PONTE (BRIDGES)
# ==============================================================================


@dp.materialized_view(
    name=f"{gold_schema}.bridge_estabelecimentos_cnaes",
    table_properties={"quality": "gold"},
)
def bridge_estabelecimentos_cnaes():
    principais = spark.read.table(f"{silver_schema}.int_cnaes_principais").select(
        "sk_estabelecimento", "fk_cnae", "tipo_cnae"
    )
    secundarios = spark.read.table(f"{silver_schema}.int_cnaes_secundarios").select(
        "sk_estabelecimento", "fk_cnae", "tipo_cnae"
    )
    cnaes = principais.unionByName(secundarios).alias("c")
    dc = spark.read.table(f"{gold_schema}.dim_cnaes").alias("dc")

    return cnaes.join(dc, F.col("dc.codigo") == F.col("c.fk_cnae"), "inner").select(
        F.col("c.sk_estabelecimento"),
        F.col("dc.sk_id").alias("sk_cnae"),
        F.col("c.tipo_cnae"),
    )


@dp.materialized_view(
    name=f"{gold_schema}.bridge_estabelecimentos_socios",
    table_properties={"quality": "gold"},
)
def bridge_estabelecimentos_socios():
    e = spark.read.table(f"{silver_schema}.int_estabelecimentos").alias("e")
    em = spark.read.table(f"{silver_schema}.int_empresas").alias("em")
    s = spark.read.table(f"{silver_schema}.int_socios").alias("s")

    return (
        e.join(em, F.col("em.cnpj_basico") == F.col("e.cnpj_basico"), "inner")
        .join(s, F.col("s.cnpj_basico") == F.col("em.cnpj_basico"), "inner")
        .select(
            F.col("e.sk_id").alias("sk_estabelecimento"),
            F.col("s.sk_id").alias("sk_socio"),
        )
    )


# ==============================================================================
# 4. TABELA FATO E AGREGAÇÕES
# ==============================================================================


@dp.materialized_view(name=f"{gold_schema}.fact_estabelecimentos", table_properties={"quality": "gold"})
@dp.expect_all_or_fail(
    {
        "sk_estabelecimento_valido": "sk_estabelecimento IS NOT NULL",
        "sk_situacoes_valido": "sk_situacoes IS NOT NULL",
        "sk_localidades_valido": "sk_localidades IS NOT NULL",
        "sk_naturezas_valido": "sk_naturezas_juridicas IS NOT NULL",
    }
)
def fact_estabelecimentos():
    e = spark.read.table(f"{silver_schema}.int_estabelecimentos").alias("e")
    dc = spark.read.table(f"{gold_schema}.dim_cadastro").alias("dc")
    nj = spark.read.table(f"{gold_schema}.dim_naturezas_juridicas").alias("nj")
    s = spark.read.table(f"{gold_schema}.dim_situacoes").alias("s")
    l = spark.read.table(f"{gold_schema}.dim_localidades").alias("l")

    def flag_binaria(condicao):
        return F.when(condicao, F.lit(1)).otherwise(F.lit(0)).cast("tinyint")

    return (
        e.join(dc, F.col("dc.sk_id") == F.col("e.sk_id"), "inner")
        .join(nj, F.col("nj.codigo") == F.col("dc.codigo_natureza_juridica"), "inner")
        .join(
            s,
            (F.col("s.codigo_identificador_matriz_filial") == F.col("e.identificador_matriz_filial"))
            & (F.col("s.codigo_situacao_cadastral") == F.col("e.situacao_cadastral"))
            & (F.col("s.codigo_motivo_situacao_cadastral") == F.col("e.motivo_situacao_cadastral"))
            & (F.col("s.codigo_situacao_especial") == F.col("e.situacao_especial")),
            "inner",
        )
        .join(
            l,
            (F.col("l.codigo_municipio") == F.col("e.municipio"))
            & (F.col("l.codigo_cidade_exterior") == F.col("e.cidade_exterior"))
            & (F.col("l.codigo_uf") == F.col("e.uf"))
            & (F.col("l.codigo_pais") == F.col("e.pais")),
            "inner",
        )
        .select(
            F.col("e.sk_id").alias("sk_estabelecimento"),
            F.coalesce(
                F.date_format("e.data_inicio_atividade", "yyyyMMdd").cast("int"),
                F.lit(-1),
            ).alias("sk_tempo_inicio_atividade"),
            F.coalesce(
                F.date_format("e.data_situacao_especial", "yyyyMMdd").cast("int"),
                F.lit(-1),
            ).alias("sk_tempo_situacoes_especiais"),
            F.coalesce(
                F.date_format("e.data_situacao_cadastral", "yyyyMMdd").cast("int"),
                F.lit(-1),
            ).alias("sk_tempo_situacoes_cadastrais"),
            F.col("s.sk_id").alias("sk_situacoes"),
            F.col("l.sk_id").alias("sk_localidades"),
            F.col("nj.sk_id").alias("sk_naturezas_juridicas"),
            flag_binaria(F.col("e.identificador_matriz_filial") == 1).alias("is_matriz"),
            flag_binaria(F.col("e.identificador_matriz_filial") == 2).alias("is_filial"),
            flag_binaria(F.col("dc.codigo_porte_empresa") == 1).alias("is_me"),
            flag_binaria(F.col("dc.codigo_porte_empresa") == 3).alias("is_epp"),
            flag_binaria(F.col("dc.codigo_porte_empresa") == 5).alias("is_demais"),
            flag_binaria(F.col("dc.opcao_simples") == "S").alias("is_simples"),
            flag_binaria(F.col("dc.opcao_mei") == "S").alias("is_mei"),
            flag_binaria(F.col("e.situacao_cadastral") == 1).alias("is_nula"),
            flag_binaria(F.col("e.situacao_cadastral") == 2).alias("is_ativa"),
            flag_binaria(F.col("e.situacao_cadastral") == 3).alias("is_suspensa"),
            flag_binaria(F.col("e.situacao_cadastral") == 4).alias("is_inapta"),
            flag_binaria(F.col("e.situacao_cadastral") == 8).alias("is_baixada"),
        )
    )


@dp.materialized_view(
    name=f"{gold_schema}.agg_fact_estabelecimentos",
    table_properties={"quality": "gold"},
)
def agg_fact_estabelecimentos():
    e = spark.read.table(f"{gold_schema}.fact_estabelecimentos")

    return e.groupBy(
        "sk_tempo_inicio_atividade",
        "sk_situacoes",
        "sk_localidades",
        "sk_naturezas_juridicas",
    ).agg(
        F.sum("is_matriz").cast("smallint").alias("qtd_matrizes"),
        F.sum("is_filial").cast("smallint").alias("qtd_filiais"),
        F.sum("is_nula").cast("smallint").alias("qtd_nulas"),
        F.sum("is_ativa").cast("smallint").alias("qtd_ativas"),
        F.sum("is_suspensa").cast("smallint").alias("qtd_suspensas"),
        F.sum("is_inapta").cast("smallint").alias("qtd_inaptas"),
        F.sum("is_baixada").cast("smallint").alias("qtd_baixadas"),
        F.sum("is_epp").cast("smallint").alias("qtd_epp"),
        F.sum("is_me").cast("smallint").alias("qtd_me"),
        F.sum("is_demais").cast("smallint").alias("qtd_demais"),
        F.sum("is_mei").cast("smallint").alias("qtd_mei"),
        F.count("sk_estabelecimento").cast("smallint").alias("qtd_estabelecimentos"),
    )


@dp.materialized_view(
    name=f"{gold_schema}.agg_fact_estabelecimentos_cnaes",
    table_properties={"quality": "gold"},
)
def agg_fact_estabelecimentos_cnaes():
    e = spark.read.table(f"{gold_schema}.fact_estabelecimentos").alias("e")
    bec = spark.read.table(f"{gold_schema}.bridge_estabelecimentos_cnaes").alias("bec")

    return (
        e.join(
            bec,
            F.col("e.sk_estabelecimento") == F.col("bec.sk_estabelecimento"),
            "inner",
        )
        .groupBy(
            F.col("bec.sk_cnae"),
            F.col("e.sk_tempo_inicio_atividade"),
            F.col("e.sk_situacoes"),
            F.col("e.sk_localidades"),
            F.col("bec.tipo_cnae"),
        )
        .agg(F.count("bec.sk_cnae").cast("smallint").alias("qtd_cnaes"))
    )
