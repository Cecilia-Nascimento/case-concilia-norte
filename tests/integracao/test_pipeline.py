"""Roda o case completo em bancos temporários, separados dos bancos de uso normal.

Só executa com TESTE_INTEGRACAO=1, porque precisa dos dois Postgres no ar.
"""
import os
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import psycopg
import pytest
from psycopg.errors import InsufficientPrivilege

from pipeline.carga import carregar_dimensoes, carregar_vendas, preparar_destino
from pipeline.conexoes import conectar_destino
from pipeline.descoberta import descobrir_empresas
from pipeline.extracao import extrair_cadastros, extrair_vendas
from pipeline.qualidade import ErroDeQualidade, checar_empresa

pytestmark = pytest.mark.skipif(
    os.environ.get("TESTE_INTEGRACAO") != "1", reason="defina TESTE_INTEGRACAO=1"
)

SCRIPTS = Path(__file__).resolve().parents[2] / "origem"
BANCO_ORIGEM = "teste_origem"
BANCO_DESTINO = "teste_destino"
OUTUBRO_1 = datetime(2026, 10, 1)
OUTUBRO_3 = datetime(2026, 10, 3)

LIQUIDO_SETEMBRO_INICIAL = {
    101: Decimal("1319695.69"),
    102: Decimal("302942.71"),
    103: Decimal("936925.60"),
    104: Decimal("2974545.16"),
}
LIQUIDO_SETEMBRO_APOS_DELTA = {
    101: Decimal("1311981.30"),
    102: Decimal("301524.95"),
    103: Decimal("931809.74"),
    104: Decimal("2946992.73"),
}


def conectar_admin_origem(banco):
    return psycopg.connect(
        host=os.environ["ORIGEM_HOST"],
        port=os.environ["ORIGEM_PORT"],
        dbname=banco,
        user="postgres",
        password=os.environ["ORIGEM_ADMIN_PASSWORD"],
        autocommit=True,
    )


def conectar_admin_destino():
    return psycopg.connect(
        host=os.environ["DESTINO_HOST"],
        port=os.environ["DESTINO_PORT"],
        dbname="postgres",
        user=os.environ["DESTINO_USER"],
        password=os.environ["DESTINO_PASSWORD"],
        autocommit=True,
    )


def recriar_banco(conexao, nome):
    conexao.execute(f"DROP DATABASE IF EXISTS {nome} WITH (FORCE)")
    conexao.execute(f"CREATE DATABASE {nome}")


def rodar_na_origem(script):
    with conectar_admin_origem(BANCO_ORIGEM) as conexao:
        conexao.execute((SCRIPTS / script).read_text(encoding="utf-8"))


@pytest.fixture(autouse=True)
def ambiente(monkeypatch, tmp_path):
    """Cada teste começa com a origem na carga inicial e o destino vazio."""
    with conectar_admin_origem("postgres") as conexao:
        recriar_banco(conexao, BANCO_ORIGEM)
    with conectar_admin_destino() as conexao:
        recriar_banco(conexao, BANCO_DESTINO)

    monkeypatch.setenv("ORIGEM_DB", BANCO_ORIGEM)
    monkeypatch.setenv("DESTINO_DB", BANCO_DESTINO)
    monkeypatch.setenv("BRUTA_DIR", str(tmp_path))
    rodar_na_origem("origem_carga_inicial.sql")


def executar(lote, referencia, ignorar=()):
    """Devolve {empresa: vendas gravadas}."""
    preparar_destino()
    extrair_cadastros(lote)
    carregar_dimensoes(lote)
    gravadas = {}
    for empresa_id in descobrir_empresas():
        if empresa_id in ignorar:
            continue
        extrair_vendas(empresa_id, lote)
        gravadas[empresa_id] = carregar_vendas(empresa_id, lote)["gravadas"]
        checar_empresa(empresa_id, lote, referencia)
    return gravadas


def consultar(consulta):
    with conectar_destino() as conexao:
        return conexao.execute(consulta).fetchall()


def liquido_setembro():
    return dict(
        consultar(
            """
            SELECT empresa_id, sum(valor_liquido)
            FROM analitico.fato_venda
            WHERE venda_valida AND data_venda BETWEEN '2026-09-01' AND '2026-09-30'
            GROUP BY empresa_id
            """
        )
    )


def test_carga_inicial_trata_os_problemas_da_origem():
    gravadas = executar("20261001T000000", OUTUBRO_1)

    assert gravadas == {101: 9000, 102: 4000, 103: 5000, 104: 6000, 106: 0}
    assert liquido_setembro() == LIQUIDO_SETEMBRO_INICIAL
    corrigidas = consultar(
        """
        SELECT count(*) FILTER (WHERE data_venda_inferida),
               count(*) FILTER (WHERE data_pagamento_inferida)
        FROM analitico.fato_venda
        """
    )
    assert corrigidas == [(6, 25)]


def test_repetir_a_carga_nao_muda_o_destino():
    executar("20261001T000000", OUTUBRO_1)
    gravadas = executar("20261001T010000", OUTUBRO_1)

    assert set(gravadas.values()) == {0}
    assert liquido_setembro() == LIQUIDO_SETEMBRO_INICIAL


def test_delta_traz_novidades_e_corrige_o_passado():
    executar("20261001T000000", OUTUBRO_1)
    rodar_na_origem("origem_delta.sql")
    gravadas = executar("20261003T000000", OUTUBRO_3)

    assert gravadas == {101: 679, 102: 298, 103: 358, 104: 438, 105: 300, 106: 0}
    assert liquido_setembro() == LIQUIDO_SETEMBRO_APOS_DELTA
    # Venda com bandeira fora do cadastro continua no fato, ligada a um registro provisório.
    assert consultar(
        """
        SELECT count(*) FROM analitico.fato_venda f
        JOIN analitico.dim_bandeira b USING (bandeira_id)
        WHERE NOT b.cadastrada
        """
    ) == [(12,)]


def test_empresa_bloqueada_recupera_o_que_perdeu():
    executar("20261001T000000", OUTUBRO_1)
    rodar_na_origem("origem_delta.sql")
    rodar_na_origem("origem_falha_ativar.sql")

    assert 103 in descobrir_empresas()
    with pytest.raises(InsufficientPrivilege):
        extrair_vendas(103, "20261003T000000")
    executar("20261003T000000", OUTUBRO_3, ignorar={103})
    assert liquido_setembro()[103] == LIQUIDO_SETEMBRO_INICIAL[103]

    rodar_na_origem("origem_falha_reverter.sql")
    gravadas = executar("20261003T010000", OUTUBRO_3)
    assert gravadas == {101: 0, 102: 0, 103: 358, 104: 0, 105: 0, 106: 0}
    assert liquido_setembro() == LIQUIDO_SETEMBRO_APOS_DELTA


def test_reconciliacao_acusa_cancelamento_perdido():
    executar("20261001T000000", OUTUBRO_1)
    with conectar_destino() as conexao:
        conexao.execute(
            """
            UPDATE analitico.fato_venda SET status = 'APROVADA'
            WHERE chave_venda = (
                SELECT min(chave_venda) FROM analitico.fato_venda
                WHERE empresa_id = 101 AND NOT venda_valida
            )
            """
        )
    with pytest.raises(ErroDeQualidade, match="reconciliacao"):
        checar_empresa(101, "20261001T000000", OUTUBRO_1)
