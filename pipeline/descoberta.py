import re

from pipeline.conexoes import conectar_origem

# pg_inherits lista as tabelas filhas mesmo quando o usuário não pode lê-las.
SQL_TABELAS_FILHAS = """
    SELECT filha.relname
    FROM pg_inherits i
    JOIN pg_class filha     ON filha.oid = i.inhrelid
    JOIN pg_class pai       ON pai.oid = i.inhparent
    JOIN pg_namespace esq   ON esq.oid = pai.relnamespace
    WHERE esq.nspname = 'origem' AND pai.relname = 'vendas'
"""


def extrair_empresa_id(nome_tabela):
    """'vendas_empresa_101' -> 101. Devolve None se o nome foge do padrão."""
    achou = re.fullmatch(r"vendas_empresa_(\d+)", nome_tabela)
    return int(achou.group(1)) if achou else None


def descobrir_empresas():
    with conectar_origem() as conexao:
        tabelas = [linha[0] for linha in conexao.execute(SQL_TABELAS_FILHAS)]

    empresas = sorted(e for e in map(extrair_empresa_id, tabelas) if e is not None)
    if not empresas:
        raise RuntimeError("Nenhuma tabela de vendas encontrada na origem.")
    return empresas


if __name__ == "__main__":
    print(descobrir_empresas())