from datetime import date, datetime, timedelta
from decimal import Decimal

from pipeline.qualidade import avaliar_frescor, avaliar_reconciliacao, comparar_totais

DIA_1 = date(2026, 9, 1)
DIA_2 = date(2026, 9, 2)
LIMITE = timedelta(hours=24)


def test_totais_iguais_conferem():
    totais = {DIA_1: (10, Decimal("100.00"), 9)}
    assert avaliar_reconciliacao(comparar_totais(totais, dict(totais)))[0] == "OK"


def test_um_centavo_de_diferenca_vira_erro():
    origem = {DIA_1: (10, Decimal("100.00"), 9)}
    destino = {DIA_1: (10, Decimal("100.01"), 9)}
    assert avaliar_reconciliacao(comparar_totais(origem, destino))[0] == "ERRO"


def test_dia_ausente_no_destino_vira_erro():
    origem = {DIA_1: (10, Decimal("100.00"), 9), DIA_2: (1, Decimal("5.00"), 1)}
    destino = {DIA_1: (10, Decimal("100.00"), 9)}
    situacao, detalhe = avaliar_reconciliacao(comparar_totais(origem, destino))
    assert situacao == "ERRO"
    assert "2026-09-02" in detalhe


def test_cancelamento_perdido_vira_erro():
    # Quantidade e valor bruto iguais: só a contagem de vendas válidas revela o problema.
    origem = {DIA_1: (10, Decimal("100.00"), 8)}
    destino = {DIA_1: (10, Decimal("100.00"), 9)}
    assert avaliar_reconciliacao(comparar_totais(origem, destino))[0] == "ERRO"


def test_frescor_dentro_e_fora_do_limite():
    referencia = datetime(2026, 10, 1)
    assert avaliar_frescor(datetime(2026, 9, 30, 22), referencia, LIMITE)[0] == "OK"
    assert avaliar_frescor(datetime(2026, 9, 29, 22), referencia, LIMITE)[0] == "ERRO"


def test_empresa_sem_vendas_gera_aviso():
    assert avaliar_frescor(None, datetime(2026, 10, 1), LIMITE)[0] == "AVISO"
