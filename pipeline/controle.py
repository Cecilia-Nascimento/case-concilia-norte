import re
from datetime import timedelta, timezone

from pipeline.conexoes import conectar_destino

# Relê um dia para trás, para pegar alterações confirmadas com atraso na origem.
MARGEM = timedelta(days=1)


def criar_lote(momento):
    """Sempre em UTC: horas de fusos diferentes quebrariam a ordem entre os lotes."""
    return momento.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%S")


def validar_lote(lote):
    """O lote precisa ordenar como texto, porque buscamos as cargas anteriores a ele."""
    if not re.fullmatch(r"\d{8}T\d{6}", lote):
        raise ValueError(f"Lote inválido: {lote!r}. Formato esperado: AAAAMMDDTHHMMSS.")
    return lote


def calcular_inicio(ultima_alteracao, margem=MARGEM):
    """Sem carga anterior devolve None, que significa ler tudo."""
    return None if ultima_alteracao is None else ultima_alteracao - margem


def buscar_inicio(empresa_id, lote):
    # "lote < atual": repetir um lote usa a mesma janela da primeira vez.
    with conectar_destino() as conexao:
        ultima_alteracao = conexao.execute(
            "SELECT max(maior_atualizado_em) FROM controle.carga WHERE empresa_id = %s AND lote < %s",
            (empresa_id, validar_lote(lote)),
        ).fetchone()[0]
    return calcular_inicio(ultima_alteracao)


def registrar_carga(conexao, lote, empresa_id, lidas, gravadas):
    """Usa a conexão da carga: dados e registro são confirmados juntos."""
    conexao.execute(
        """
        INSERT INTO controle.carga
            (lote, empresa_id, maior_atualizado_em, linhas_lidas, linhas_gravadas)
        SELECT %s, %s, max(atualizado_em), %s, %s FROM stg_vendas
        ON CONFLICT (lote, empresa_id) DO UPDATE
        SET maior_atualizado_em = EXCLUDED.maior_atualizado_em,
            linhas_lidas        = EXCLUDED.linhas_lidas,
            linhas_gravadas     = EXCLUDED.linhas_gravadas,
            carregado_em        = now()
        """,
        (lote, empresa_id, lidas, gravadas),
    )


def fotografar_liquido(conexao, lote, empresa_id):
    """Repetir o lote mantém a primeira fotografia: ela mostra como o destino estava naquele momento."""
    conexao.execute(
        """
        INSERT INTO controle.retrato_mensal (lote, empresa_id, ano_mes, vendas_validas, valor_liquido)
        SELECT %s, empresa_id, d.ano_mes, count(*), sum(valor_liquido)
        FROM analitico.fato_venda f
        JOIN analitico.dim_data d ON d.data = f.data_venda
        WHERE f.empresa_id = %s AND f.venda_valida
        GROUP BY empresa_id, d.ano_mes
        ON CONFLICT DO NOTHING
        """,
        (lote, empresa_id),
    )
