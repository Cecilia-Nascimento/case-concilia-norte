from pathlib import Path

import pyarrow.parquet as pq

from pipeline.conexoes import conectar_destino
from pipeline.controle import fotografar_liquido, registrar_carga
from pipeline.extracao import ESQUEMAS_CADASTROS, caminho_cadastro, caminho_vendas

PASTA_SQL = Path(__file__).resolve().parent.parent / "sql"

# Tabelas temporárias: existem só nesta conexão e somem no fim da transação.
SQL_STAGING_CADASTROS = """
    CREATE TEMP TABLE stg_empresa (
        empresa_id integer, nome_fantasia text, segmento text, ativa boolean, criada_em timestamp
    ) ON COMMIT DROP;
    CREATE TEMP TABLE stg_loja (
        loja_id integer, empresa_id integer, nome text, cidade text, uf text, atualizado_em timestamp
    ) ON COMMIT DROP;
    CREATE TEMP TABLE stg_bandeira (
        bandeira_id smallint, codigo text, nome text
    ) ON COMMIT DROP;
    CREATE TEMP TABLE stg_modalidade (
        modalidade_id smallint, codigo text, descricao text
    ) ON COMMIT DROP;
"""

SQL_STAGING_VENDAS = """
    CREATE TEMP TABLE stg_vendas (
        venda_id bigint, chave_venda text, empresa_id integer, loja_id integer,
        bandeira_id smallint, modalidade_id smallint, nsu text, data_venda timestamp,
        valor_bruto numeric(14,2), taxa_mdr_pct numeric(5,2), valor_liquido numeric(14,2),
        qtd_parcelas smallint, data_prevista_pagamento date, status text, atualizado_em timestamp
    ) ON COMMIT DROP;
"""


def ler_sql(nome):
    return (PASTA_SQL / nome).read_text(encoding="utf-8")


def copiar_parquet(conexao, arquivo, tabela):
    """Copia o Parquet para a tabela com COPY, bem mais rápido que INSERT linha a linha."""
    dados = pq.ParquetFile(arquivo).read()
    colunas = ", ".join(dados.column_names)
    with conexao.cursor() as cursor:
        with cursor.copy(f"COPY {tabela} ({colunas}) FROM STDIN") as copia:
            for linha in zip(*(coluna.to_pylist() for coluna in dados.columns)):
                copia.write_row(linha)
    return dados.num_rows


def preparar_destino():
    """Cria o que ainda não existe. Pode rodar em toda execução."""
    with conectar_destino() as conexao:
        conexao.execute(ler_sql("01_modelo.sql"))


def carregar_dimensoes(lote):
    # O with confirma tudo no fim (commit) ou desfaz tudo se houver erro (rollback).
    with conectar_destino() as conexao:
        conexao.execute(SQL_STAGING_CADASTROS)
        for nome in ESQUEMAS_CADASTROS:
            copiar_parquet(conexao, caminho_cadastro(nome, lote), f"stg_{nome}")
        conexao.execute(ler_sql("02_carregar_dimensoes.sql"))


def carregar_vendas(empresa_id, lote):
    with conectar_destino() as conexao:
        conexao.execute(SQL_STAGING_VENDAS)
        lidas = copiar_parquet(conexao, caminho_vendas(empresa_id, lote), "stg_vendas")

        cursor = conexao.execute(ler_sql("03_carregar_vendas.sql"))
        while cursor.nextset():  # o arquivo tem dois comandos; o último é o da fato_venda
            pass
        gravadas = cursor.rowcount
        registrar_carga(conexao, lote, empresa_id, lidas, gravadas)
        fotografar_liquido(conexao, lote, empresa_id)
    return {"empresa_id": empresa_id, "lidas": lidas, "gravadas": gravadas}
