# Guia de operação

O que fazer quando a DAG `vendas_cartao` fica vermelha.

## 1. Descubra o que falhou

No Airflow, abra a execução, veja a aba de tarefas e abra os logs da que está em vermelho. Tarefas com "Falha no upstream" não são a causa: elas só não rodaram porque a anterior falhou.

Para ver o resumo da última execução:

```bash
docker compose exec destino psql -U pipeline -d analitico -f /sql/evidencias_lote.sql
```

A empresa que falhou na extração ou na carga não aparece nesse resumo.

## 2. Aja conforme a causa

| Mensagem ou sintoma | Causa provável | O que fazer |
|---|---|---|
| `Sem acesso às vendas da empresa X` | A permissão de leitura foi retirada na origem | Pedir o acesso ao dono da origem. Depois, acionar a DAG: ela recupera o que faltou |
| `reconciliacao: N dia(s) com divergência` | Dado alterado sem mudar `atualizado_em`, venda apagada na origem ou erro de regra | Ver os dias divergentes (passo 3) e reprocessar a empresa (passo 4) |
| `frescor: último dado de ...` | A origem parou de receber vendas, ou a DAG foi acionada sem `referencia` nos dados do case | Conferir a `referencia`. Se estiver certa, avisar o dono da origem |
| AVISO `bandeira_sem_cadastro` | Bandeira nova usada antes de ser cadastrada | Pedir o cadastro na origem. Na execução seguinte, o nome é atualizado sozinho |
| AVISO `datas_inferidas` aumentando | A origem voltou a gravar datas inválidas | Avisar o dono da origem. As vendas já estão corrigidas no destino |
| `violates foreign key constraint` | Venda aponta para loja ou modalidade fora do cadastro | Pedir o cadastro na origem e acionar a DAG de novo |
| `violates check constraint` no `status` | A origem criou um status novo | Definir se ele conta como venda válida e incluir a regra em `sql/01_modelo.sql` |
| `Connection refused` | Um dos bancos está desligado | `docker compose up -d --wait` |

## 3. Veja os dias com divergência

```sql
SELECT *
FROM controle.reconciliacao
WHERE NOT confere
ORDER BY lote DESC, empresa_id, dia;
```

## 4. Reprocesse uma empresa do zero

Apague o histórico de cargas da empresa e acione a DAG. Sem marcador, o pipeline relê todas as vendas dela e corrige as diferenças.

```bash
docker compose exec destino psql -U pipeline -d analitico -c "DELETE FROM controle.carga WHERE empresa_id = 103;"
```

Vendas que foram **apagadas** na origem continuam no destino mesmo depois disso, e a reconciliação segue acusando a diferença. Elas precisam ser removidas manualmente, depois de confirmadas com o dono da origem.
