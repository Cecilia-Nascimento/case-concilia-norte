from datetime import datetime

import pytest

from pipeline.controle import calcular_inicio, validar_lote


def test_primeira_carga_le_tudo():
    assert calcular_inicio(None) is None


def test_carga_seguinte_volta_um_dia():
    assert calcular_inicio(datetime(2026, 9, 30, 23, 59, 59)) == datetime(2026, 9, 29, 23, 59, 59)


def test_lote_valido():
    assert validar_lote("20261224T151000") == "20261224T151000"


@pytest.mark.parametrize("lote", ["teste", "2026-12-24", "20261224T1510", ""])
def test_lote_invalido(lote):
    with pytest.raises(ValueError):
        validar_lote(lote)
