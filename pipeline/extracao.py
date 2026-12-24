import os
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from psycopg import sql

from pipeline.conexoes import conectar_origem
from pipeline.descoberta import descobrir_empresas

# Tipos iguais aos da origem. Dinheiro em decimal, nunca em float.
ESQUEMA_VENDAS = pa.schema(
    [
        ("venda_id", pa.int64()),
        ("chave_venda", pa.string()),
        ("empresa_id", pa.int32()),
        ("loja_id", pa.int32()),
        ("bandeira_id", pa.int16()),
        ("modalidade_id", pa.int16()),
        ("nsu", pa.string()),
        ("data_venda", pa.timestamp("us")),
        ("valor_bruto", pa.decimal128(14, 2)),
        ("taxa_mdr_pct", pa.decimal128(5, 2)),
        ("valor_liquido", pa.decimal128(14, 2)),
        ("qtd_parcelas", pa.int16()),
        ("data_prevista_pagamento", pa.date32()),
        ("status", pa.string()),
        ("atualizado_em", pa.timestamp("us")),
    ]
)

# Tabelas pequenas de apoio: lidas por inteiro em toda execução.
ESQUEMAS_CADASTROS = {
    "empresa": pa.schema(
        [
            ("empresa_id", pa.int32()),
            ("nome_fantasia", pa.string()),
            ("segmento", pa.string()),
            ("ativa", pa.bool_()),
            ("criada_em", pa.timestamp("us")),
        ]
    ),
    "loja": pa.schema(
        [
            ("loja_id", pa.int32()),
            ("empresa_id", pa.int32()),
            ("nome", pa.string()),
            ("cidade", pa.string()),
            ("uf", pa.string()),
            ("atualizado_em", pa.timestamp("us")),
        ]
    ),
    "bandeira": pa.schema(
        [
            ("bandeira_id", pa.int16()),
            ("codigo", pa.string()),
            ("nome", pa.string()),
        ]
    ),
    "modalidade": pa.schema(
        [
            ("modalidade_id", pa.int16()),
            ("codigo", pa.string()),
            ("descricao", pa.string()),
        ]
    ),
}


def pasta_bruta():
    return Path(os.environ.get("BRUTA_DIR", "dados/bruta"))


def caminho_vendas(empresa_id, lote):
    return pasta_bruta() / "vendas" / f"empresa={empresa_id}" / f"lote={lote}" / "vendas.parquet"


def caminho_cadastro(nome, lote):
    return pasta_bruta() / nome / f"lote={lote}" / f"{nome}.parquet"


def gravar_parquet(linhas, esquema, destino):
    """Grava em arquivo temporário e só depois troca pelo definitivo."""
    colunas = list(zip(*linhas)) or [[] for _ in esquema]
    tabela = pa.table(
        [pa.array(valores, type=campo.type) for valores, campo in zip(colunas, esquema)],
        schema=esquema,
    )
    destino.parent.mkdir(parents=True, exist_ok=True)
    temporario = destino.with_suffix(".tmp")
    pq.write_table(tabela, temporario)
    os.replace(temporario, destino)


def extrair_tabela(tabela, esquema, destino):
    consulta = sql.SQL("SELECT {colunas} FROM origem.{tabela}").format(
        colunas=sql.SQL(", ").join(map(sql.Identifier, esquema.names)),
        tabela=sql.Identifier(tabela),
    )
    with conectar_origem() as conexao:
        linhas = conexao.execute(consulta).fetchall()

    gravar_parquet(linhas, esquema, destino)
    return {"tabela": tabela, "linhas": len(linhas), "arquivo": str(destino)}


def extrair_vendas(empresa_id, lote):
    return extrair_tabela(
        f"vendas_empresa_{empresa_id}", ESQUEMA_VENDAS, caminho_vendas(empresa_id, lote)
    )


def extrair_cadastros(lote):
    return [
        extrair_tabela(nome, esquema, caminho_cadastro(nome, lote))
        for nome, esquema in ESQUEMAS_CADASTROS.items()
    ]


if __name__ == "__main__":
    lote = sys.argv[1]
    resultados = extrair_cadastros(lote)
    resultados += [extrair_vendas(empresa_id, lote) for empresa_id in descobrir_empresas()]
    for r in resultados:
        print(f"{r['tabela']}: {r['linhas']} linhas")
