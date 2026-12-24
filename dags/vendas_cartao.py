"""Leva as vendas de cartão da origem até o modelo analítico, uma empresa por vez em paralelo."""
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from airflow.sdk import Param, dag, get_current_context, task, task_group
from airflow.sdk.exceptions import AirflowFailException
from psycopg.errors import InsufficientPrivilege

from pipeline import carga, controle, descoberta, extracao, qualidade

FUSO_ORIGEM = ZoneInfo("America/Sao_Paulo")


def nomear_tarefa(empresa_id):
    # Mostra "empresa 103" na tela do Airflow, em vez de só um índice.
    get_current_context()["empresa"] = f"empresa {empresa_id}"


@dag(
    schedule=None,  # origem estática: disparo manual. Em produção, "0 5 * * *".
    catchup=False,
    max_active_runs=1,  # duas execuções ao mesmo tempo disputariam o mesmo watermark
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=30),
        "execution_timeout": timedelta(minutes=10),
    },
    params={
        "referencia": Param(
            None,
            type=["null", "string"],
            description="Data usada no frescor, ex.: 2026-10-01T00:00:00. Vazio = momento da execução.",
        )
    },
    tags=["concilia-norte"],
)
def vendas_cartao():
    @task
    def definir_lote():
        # run_after não muda em retry nem em reexecução: o lote continua o mesmo.
        return controle.criar_lote(get_current_context()["dag_run"].run_after)

    @task
    def preparar_destino():
        carga.preparar_destino()

    @task
    def extrair_cadastros(lote):
        extracao.extrair_cadastros(lote)

    @task
    def carregar_dimensoes(lote):
        carga.carregar_dimensoes(lote)

    @task
    def descobrir_empresas():
        return descoberta.descobrir_empresas()

    @task_group
    def por_empresa(empresa_id, lote):
        @task(map_index_template="{{ empresa }}")
        def extrair(empresa_id, lote):
            nomear_tarefa(empresa_id)
            try:
                return extracao.extrair_vendas(empresa_id, lote)
            except InsufficientPrivilege as erro:
                # Falta de permissão não se resolve tentando de novo: falha na hora, sem retry.
                raise AirflowFailException(f"Sem acesso às vendas da empresa {empresa_id}") from erro

        @task(map_index_template="{{ empresa }}")
        def carregar(empresa_id, lote):
            nomear_tarefa(empresa_id)
            return carga.carregar_vendas(empresa_id, lote)

        @task(map_index_template="{{ empresa }}")
        def checar_qualidade(empresa_id, lote):
            nomear_tarefa(empresa_id)
            contexto = get_current_context()
            informada = contexto["params"]["referencia"]
            referencia = (
                datetime.fromisoformat(informada)
                if informada
                else contexto["dag_run"].run_after.astimezone(FUSO_ORIGEM).replace(tzinfo=None)
            )
            try:
                resultados = qualidade.checar_empresa(empresa_id, lote, referencia)
            except qualidade.ErroDeQualidade as erro:
                raise AirflowFailException(str(erro)) from erro
            for nome, (situacao, detalhe) in resultados.items():
                print(f"{situacao:<5} {nome}: {detalhe}")

        extrair(empresa_id, lote) >> carregar(empresa_id, lote) >> checar_qualidade(empresa_id, lote)

    lote = definir_lote()
    dimensoes = carregar_dimensoes(lote)
    empresas = descobrir_empresas()

    preparar_destino() >> extrair_cadastros(lote) >> dimensoes >> empresas
    por_empresa.partial(lote=lote).expand(empresa_id=empresas)


vendas_cartao()
