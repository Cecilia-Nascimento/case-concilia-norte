import pytest

from pipeline.descoberta import extrair_empresa_id


@pytest.mark.parametrize(
    "nome_tabela, esperado",
    [
        ("vendas_empresa_101", 101),
        ("vendas_empresa_2050", 2050),
        ("vendas_empresa_", None),
        ("vendas_empresa_101_backup", None),
        ("vendas", None),
    ],
)
def test_extrair_empresa_id(nome_tabela, esperado):
    assert extrair_empresa_id(nome_tabela) == esperado