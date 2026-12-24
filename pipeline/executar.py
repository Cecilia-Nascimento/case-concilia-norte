"""Roda o pipeline completo sem o Airflow, para desenvolvimento."""
import sys
from datetime import datetime

from pipeline.carga import carregar_dimensoes, carregar_vendas
from pipeline.controle import validar_lote
from pipeline.descoberta import descobrir_empresas
from pipeline.extracao import extrair_cadastros, extrair_vendas


def executar(lote):
    validar_lote(lote)
    print(f"lote {lote}")
    extrair_cadastros(lote)
    carregar_dimensoes(lote)
    for empresa_id in descobrir_empresas():
        extrair_vendas(empresa_id, lote)
        r = carregar_vendas(empresa_id, lote)
        print(f"empresa {empresa_id}: {r['lidas']} lidas, {r['gravadas']} gravadas")


if __name__ == "__main__":
    executar(sys.argv[1] if len(sys.argv) > 1 else datetime.now().strftime("%Y%m%dT%H%M%S"))
