import os
from datetime import timedelta
from decimal import Decimal

from psycopg import sql

from pipeline.conexoes import conectar_destino, conectar_origem

# Origem sem duplicatas e pelo dia da chave, para comparar com o mesmo grão do fato.
SQL_TOTAIS_ORIGEM = """
    SELECT to_date(split_part(chave_venda, '-', 4), 'YYYYMMDD') AS dia,
           count(*),
           sum(valor_bruto),
           count(*) FILTER (WHERE status <> 'CANCELADA')
    FROM (
        SELECT DISTINCT ON (chave_venda) chave_venda, valor_bruto, status
        FROM origem.{tabela}
        ORDER BY chave_venda, atualizado_em DESC, venda_id DESC
    ) AS vendas
    GROUP BY 1
"""

SQL_TOTAIS_DESTINO = """
    SELECT data_venda, count(*), sum(valor_bruto), count(*) FILTER (WHERE venda_valida)
    FROM analitico.fato_venda
    WHERE empresa_id = %s
    GROUP BY 1
"""

SQL_SITUACAO_DESTINO = """
    SELECT max(f.atualizado_em),
           count(*) FILTER (WHERE NOT b.cadastrada),
           count(*) FILTER (WHERE f.data_venda_inferida OR f.data_pagamento_inferida)
    FROM analitico.fato_venda f
    JOIN analitico.dim_bandeira b USING (bandeira_id)
    WHERE f.empresa_id = %s
"""


class ErroDeQualidade(Exception):
    pass


def comparar_totais(origem, destino):
    """Recebe {dia: (qtd, bruto, qtd_valida)} dos dois lados e compara todos os dias."""
    vazio = (0, Decimal("0"), 0)
    return [
        {
            "dia": dia,
            "origem": origem.get(dia, vazio),
            "destino": destino.get(dia, vazio),
            "confere": origem.get(dia, vazio) == destino.get(dia, vazio),
        }
        for dia in sorted(origem.keys() | destino.keys())
    ]


def avaliar_reconciliacao(comparacao):
    divergentes = [c["dia"] for c in comparacao if not c["confere"]]
    if divergentes:
        dias = ", ".join(str(d) for d in divergentes[:5])
        return "ERRO", f"{len(divergentes)} dia(s) com divergência: {dias}"
    return "OK", f"{len(comparacao)} dia(s) conferem"


def avaliar_frescor(ultima_alteracao, referencia, limite):
    if ultima_alteracao is None:
        return "AVISO", "empresa sem nenhuma venda"
    atraso = referencia - ultima_alteracao
    situacao = "ERRO" if atraso > limite else "OK"
    return situacao, f"último dado de {ultima_alteracao}, limite de {limite}"


def avaliar_contagem(quantidade, descricao):
    return ("AVISO" if quantidade else "OK"), f"{quantidade} {descricao}"


def ler_totais(conexao, consulta, parametros=()):
    return {dia: (qtd, bruto, validas) for dia, qtd, bruto, validas in conexao.execute(consulta, parametros)}


def checar_empresa(empresa_id, lote, referencia):
    """Grava o resultado das checagens e só depois falha, para o motivo ficar registrado."""
    limite = timedelta(hours=int(os.environ.get("FRESCOR_LIMITE_HORAS", "24")))
    consulta_origem = sql.SQL(SQL_TOTAIS_ORIGEM).format(
        tabela=sql.Identifier(f"vendas_empresa_{empresa_id}")
    )
    with conectar_origem() as conexao:
        origem = ler_totais(conexao, consulta_origem)

    with conectar_destino() as conexao:
        destino = ler_totais(conexao, SQL_TOTAIS_DESTINO, (empresa_id,))
        ultima, sem_cadastro, inferidas = conexao.execute(
            SQL_SITUACAO_DESTINO, (empresa_id,)
        ).fetchone()

        comparacao = comparar_totais(origem, destino)
        resultados = {
            "reconciliacao": avaliar_reconciliacao(comparacao),
            "frescor": avaliar_frescor(ultima, referencia, limite),
            "bandeira_sem_cadastro": avaliar_contagem(sem_cadastro, "venda(s) com bandeira fora do cadastro"),
            "datas_inferidas": avaliar_contagem(inferidas, "venda(s) com data corrigida"),
        }
        registrar(conexao, lote, empresa_id, comparacao, resultados)

    erros = [f"{nome}: {detalhe}" for nome, (situacao, detalhe) in resultados.items() if situacao == "ERRO"]
    if erros:
        raise ErroDeQualidade(f"empresa {empresa_id}: " + "; ".join(erros))
    return resultados


def registrar(conexao, lote, empresa_id, comparacao, resultados):
    # Apaga e regrava o mesmo lote: repetir a checagem não duplica o histórico.
    for tabela in ("reconciliacao", "checagem"):
        conexao.execute(
            sql.SQL("DELETE FROM controle.{} WHERE lote = %s AND empresa_id = %s").format(sql.Identifier(tabela)),
            (lote, empresa_id),
        )
    with conexao.cursor() as cursor:
        cursor.executemany(
            """
            INSERT INTO controle.reconciliacao
                (lote, empresa_id, dia, qtd_origem, qtd_destino, bruto_origem, bruto_destino,
                 qtd_valida_origem, qtd_valida_destino, confere)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            [
                (lote, empresa_id, c["dia"], c["origem"][0], c["destino"][0], c["origem"][1],
                 c["destino"][1], c["origem"][2], c["destino"][2], c["confere"])
                for c in comparacao
            ],
        )
        cursor.executemany(
            "INSERT INTO controle.checagem (lote, empresa_id, checagem, situacao, detalhe) VALUES (%s, %s, %s, %s, %s)",
            [(lote, empresa_id, nome, situacao, detalhe) for nome, (situacao, detalhe) in resultados.items()],
        )
