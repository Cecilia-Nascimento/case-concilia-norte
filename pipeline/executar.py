"""Roda o pipeline completo sem o Airflow, para desenvolvimento."""
import argparse
from datetime import datetime

from pipeline.carga import carregar_dimensoes, carregar_vendas, preparar_destino
from pipeline.controle import validar_lote
from pipeline.descoberta import descobrir_empresas
from pipeline.extracao import extrair_cadastros, extrair_vendas
from pipeline.qualidade import checar_empresa


def executar(lote, referencia):
    validar_lote(lote)
    print(f"lote {lote}, referência {referencia}")
    preparar_destino()
    extrair_cadastros(lote)
    carregar_dimensoes(lote)
    for empresa_id in descobrir_empresas():
        extrair_vendas(empresa_id, lote)
        r = carregar_vendas(empresa_id, lote)
        print(f"empresa {empresa_id}: {r['lidas']} lidas, {r['gravadas']} gravadas")
        for nome, (situacao, detalhe) in checar_empresa(empresa_id, lote, referencia).items():
            print(f"    {situacao:<5} {nome}: {detalhe}")


if __name__ == "__main__":
    agora = datetime.now()
    parser = argparse.ArgumentParser()
    parser.add_argument("--lote", default=agora.strftime("%Y%m%dT%H%M%S"))
    parser.add_argument("--referencia", type=datetime.fromisoformat, default=agora)
    argumentos = parser.parse_args()
    executar(argumentos.lote, argumentos.referencia)
