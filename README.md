# Concilia Norte: pipeline de vendas de cartão

[![testes](https://github.com/Cecilia-Nascimento/case-concilia-norte/actions/workflows/testes.yml/badge.svg)](https://github.com/Cecilia-Nascimento/case-concilia-norte/actions/workflows/testes.yml)

Pipeline que leva as vendas de cartão de um Postgres transacional até um modelo analítico, com carga inicial, carga incremental e checagens de qualidade, orquestrado pelo Apache Airflow. O modelo responde quanto cada empresa vendeu e quanto tem a receber em cada data.

```mermaid
flowchart LR
    O[(Origem<br/>Postgres)] -->|uma leitura por empresa| B[Camada bruta<br/>Parquet por empresa e lote]
    B -->|COPY| S[Staging<br/>temporária]
    S -->|corrige, deduplica e faz upsert| A[(Camada analítica<br/>modelo estrela)]
    O -.->|reconciliação| Q{Checagens}
    A -.-> Q
```

**Resultado em números**

| | Carga inicial | Após o delta |
|---|---:|---:|
| Linhas na origem | 24.008 | 25.891 |
| Vendas no destino, sem duplicatas | 24.000 | 25.883 |
| Dias reconciliados sem divergência | 120 de 120 | 130 de 130 |

## Sumário

1. [Como executar](#como-executar)
2. [Como funciona](#como-funciona)
3. [Problemas encontrados nos dados](#problemas-encontrados-nos-dados)
4. [Decisões e trade-offs](#decisões-e-trade-offs)
5. [Checagens de qualidade](#checagens-de-qualidade)
6. [Falhas e recuperação](#falhas-e-recuperação)
7. [Evidências de execução](#evidências-de-execução)
8. [Consultas analíticas](#consultas-analíticas)
9. [Premissas](#premissas)
10. [O que faria com mais tempo](#o-que-faria-com-mais-tempo)

## Como executar

**Pré-requisitos:** Docker com Compose v2 e cerca de 4 GB de memória livres para os containers.

**1. Configure e suba o ambiente**

```bash
git clone https://github.com/Cecilia-Nascimento/case-concilia-norte.git
cd case-concilia-norte
cp .env.example .env
mkdir -p logs dados
docker compose up -d --wait
```

No Linux, rode `echo "AIRFLOW_UID=$(id -u)" >> .env` antes do último comando, para o Airflow poder gravar nas pastas `logs` e `dados`.

**2. Crie a origem com as vendas de setembro**

```bash
docker compose exec origem psql -U postgres -d concilia -v ON_ERROR_STOP=1 -q -f /scripts/origem_carga_inicial.sql
```

**3. Rode a carga inicial**

Abra http://localhost:8080, entre na DAG `vendas_cartao`, tire-a da pausa e clique em **Acionar** com `referencia` = `2026-10-01T00:00:00`.

A `referencia` é a data usada na checagem de frescor. Sem ela, vale o momento da execução, e a checagem acusa atraso, porque os dados do case param em outubro de 2026.

**4. Aplique o delta e rode a carga incremental**

```bash
docker compose exec origem psql -U postgres -d concilia -v ON_ERROR_STOP=1 -q -f /scripts/origem_delta.sql
```

Acione a DAG de novo com `referencia` = `2026-10-03T00:00:00`.

**5. Simule a falha e a recuperação**

```bash
docker compose exec origem psql -U postgres -d concilia -f /scripts/origem_falha_ativar.sql
# acione a DAG: a empresa 103 falha e as demais terminam
docker compose exec origem psql -U postgres -d concilia -f /scripts/origem_falha_reverter.sql
# acione a DAG: a 103 volta a ser carregada
```

**Outros comandos**

```bash
# Resumo da última execução: volumes, checagens e reconciliação
docker compose exec destino psql -U pipeline -d analitico -f /sql/evidencias_lote.sql

# Testes unitários (Python 3.11 ou mais novo, com requirements.txt instalado)
python -m pytest -q

# Todos os testes, incluindo o case completo em bancos temporários (com os containers no ar)
TESTE_INTEGRACAO=1 python -m pytest -q

# Recomeçar do zero: apaga os bancos. Apague também a pasta dados/bruta
docker compose down -v
```

## Como funciona

| Pasta | Conteúdo |
|---|---|
| `dags/` | A DAG: ordem das tarefas, retry e tratamento de falhas |
| `pipeline/` | A lógica em Python: descoberta, extração, carga, controle e qualidade |
| `sql/` | Modelo de dados, regras de tratamento e consultas analíticas |
| `tests/` | Testes unitários e, em `tests/integracao`, o case completo |
| `origem/` | Scripts recebidos no case e as consultas de perfil da origem |
| `docs/` | Análise da origem, evidências e resultados |

**A DAG**

```
definir_lote
preparar_destino → extrair_cadastros → carregar_dimensoes → descobrir_empresas
                                                                  │
                                  uma trilha por empresa: extrair → carregar → checar_qualidade
```

As trilhas são criadas em tempo de execução, uma para cada tabela `vendas_empresa_<id>` encontrada. A empresa 105, que surge no delta, ganhou a própria trilha sem mudança no código.

**As duas camadas do destino:** a bruta fica em arquivos Parquet (`dados/bruta`), como veio da origem; a analítica fica no Postgres, já tratada.

**O modelo:** `fato_venda` tem uma linha por venda (`chave_venda`) e se liga a `dim_empresa`, `dim_loja`, `dim_bandeira`, `dim_modalidade` e `dim_data`. O schema `controle` guarda o histórico de cargas, as checagens e a fotografia do valor líquido por lote.

**Os testes** rodam no GitHub Actions a cada envio. Os 19 unitários cobrem a lógica que não depende de banco. Os 5 de integração criam bancos temporários e executam o case: carga inicial, repetição, delta, falha e recuperação da empresa 103 e um cancelamento perdido de propósito.

## Problemas encontrados nos dados

| Problema | Onde | Tamanho | Tratamento |
|---|---|---|---|
| Venda duplicada: mesma `chave_venda`, outro `venda_id` | 102 | 8 vendas | Fica a de maior `atualizado_em`, com desempate por `venda_id` |
| `data_venda` = 1900-01-01 | 103 | 6 vendas | Usa a data contida na `chave_venda` |
| `data_prevista_pagamento` = 1900-01-01 ou 2999-12-31 | 101 e 104 | 25 vendas, R$ 5.575,03 líquidos | Data da venda + prazo da modalidade |
| `bandeira_id` = 6 fora do cadastro, só no delta | 103 | 12 vendas, R$ 2.573,65 brutos | Mantém a venda, cria bandeira provisória e avisa |
| Empresa com a tabela vazia | 106 | 0 vendas | Não é erro: gera aviso |

As duas correções de data foram validadas antes de virar regra. A data da chave é igual à `data_venda` em todas as outras linhas, e o prazo é fixo em todas as vendas com datas válidas: 1 dia no débito e 30 nas demais modalidades. As linhas corrigidas ficam marcadas em `data_venda_inferida` e `data_pagamento_inferida`, e o valor original continua na camada bruta.

A análise completa está em [docs/qualidade_origem.md](docs/qualidade_origem.md).

## Decisões e trade-offs

| Decisão | Por quê | O que abri mão |
|---|---|---|
| **Descobrir tabelas pelo `pg_inherits`** | O `information_schema` só mostra o que o usuário pode ler. Sem permissão na 103, ela sumiria da lista, e a execução terminaria verde e incompleta | Depende de um catálogo específico do Postgres |
| **Bruta em Parquet, por empresa e lote** | Preserva o dado como veio e permite reprocessar sem voltar à origem | Uma camada a mais do que carregar direto no banco |
| **Tratamento em SQL no Postgres** | Decimal exato e regras legíveis, na mesma transação da carga | Menos fôlego que Spark. Para 26 mil linhas, Spark só traria complexidade |
| **Postgres como destino** | Transação e `ON CONFLICT` tornam a idempotência simples de garantir | Em bilhões de linhas, um banco colunar como o ClickHouse consultaria mais rápido |
| **Incremental por `atualizado_em`** | Pega vendas novas e também cancelamentos e ajustes de vendas antigas | Não enxerga linhas apagadas na origem; a reconciliação acusa |
| **Marcador por empresa, com margem de 1 dia** | Se uma empresa falha, só ela fica para trás. A margem cobre alterações confirmadas com atraso | Relê algumas linhas, que o upsert ignora |
| **Staging temporária e carga em uma transação** | O destino nunca fica vazio nem pela metade durante a escrita | A carga de cada empresa precisa caber em uma transação |
| **Canceladas ficam no fato, com `venda_valida = false`** | Permite reconciliar e auditar | Toda consulta precisa filtrar `venda_valida` |
| **Dimensões tipo 1, que sobrescrevem** | Simples, e o histórico fica na bruta | Relatório antigo mostra o nome atual da loja |

**Como a idempotência é garantida:** o lote identifica a execução e não muda em caso de retry; o Parquet do mesmo lote é substituído; a `chave_venda` é chave primária do fato; e o upsert só grava linha que mudou de fato, sem deixar um lote antigo sobrescrever uma versão mais nova.

## Checagens de qualidade

Rodam por empresa, depois de cada carga, e ficam registradas em `controle.checagem` e `controle.reconciliacao`.

| Checagem | O que compara | Se falhar |
|---|---|---|
| Reconciliação | Quantidade de vendas, soma de `valor_bruto` e quantidade de vendas válidas, por dia, entre origem e destino | **ERRO**: a tarefa e a execução ficam vermelhas |
| Frescor | Se a última alteração tem no máximo 24 horas em relação à `referencia` | **ERRO** |
| Bandeira sem cadastro | Vendas com bandeira provisória | **AVISO**: registra e segue |
| Datas inferidas | Vendas com data corrigida | **AVISO** |

**Por que comparar também as vendas válidas:** se um cancelamento se perder, a quantidade e o valor bruto continuam iguais. Só a contagem de válidas revela o erro.

**Quando dá ERRO**, os dados daquela empresa já foram gravados e devem ser tratados como não confiáveis até a correção. As outras empresas não são afetadas.

## Falhas e recuperação

- **Falha temporária**, como queda de rede: o Airflow tenta mais 2 vezes, com 30 segundos de intervalo.
- **Falta de permissão ou erro de qualidade:** falha na hora, sem retry, porque repetir não resolve.
- **Uma empresa falha:** as demais terminam normalmente, e a execução fica vermelha. A empresa com falha mantém os dados da última carga boa, e o marcador dela não avança. Resolvida a causa, a execução seguinte recupera o que faltou. Bloqueando a 103 junto com o delta, a recuperação grava as 358 vendas que ela perdeu, e as outras empresas gravam 0.

**Reprocessar uma empresa do zero:** apague o histórico de cargas dela e acione a DAG. Sem marcador, o pipeline relê tudo e corrige as diferenças.

```bash
docker compose exec destino psql -U pipeline -d analitico -c "DELETE FROM controle.carga WHERE empresa_id = 103;"
```

O [guia de operação](docs/operacao.md) mostra o que fazer em cada tipo de falha.

## Evidências de execução

| Execução | Captura | Checagens | Resultado |
|---|---|---|---|
| Carga inicial | [imagem](docs/evidencias/01_carga_inicial.png) | [saída](docs/evidencias/01_carga_inicial.txt) | 24.008 lidas, 24.000 gravadas |
| Repetição sem mudanças | [imagem](docs/evidencias/02_repeticao.png) | [saída](docs/evidencias/02_repeticao.txt) | 0 gravadas |
| Carga incremental | [imagem](docs/evidencias/03_carga_incremental.png) | [saída](docs/evidencias/03_carga_incremental.txt) | 2.789 lidas, 2.073 gravadas |
| Falha na empresa 103 | [imagem](docs/evidencias/04_falha_103.png) | [saída](docs/evidencias/04_falha_103.txt) | 103 falha, outras 5 concluem |
| Recuperação | [imagem](docs/evidencias/05_recuperacao.png) | [saída](docs/evidencias/05_recuperacao.txt) | 6 empresas concluem |

**Carga inicial**
![Carga inicial](docs/evidencias/01_carga_inicial.png)

**Carga incremental, com a empresa 105 descoberta**
![Carga incremental](docs/evidencias/03_carga_incremental.png)

**Falha forçada na empresa 103**
![Falha na empresa 103](docs/evidencias/04_falha_103.png)

### Saída das checagens nas duas cargas

Todas as reconciliações conferem nas duas cargas. Os avisos são de problemas já tratados: datas corrigidas, bandeira sem cadastro e empresa sem vendas.

<details>
<summary>Carga inicial</summary>

```
Lote 20261224T190805

Linhas por empresa
 empresa_id | linhas_lidas | linhas_gravadas 
------------+--------------+-----------------
        101 |         9000 |            9000
        102 |         4008 |            4000
        103 |         5000 |            5000
        104 |         6000 |            6000
        106 |            0 |               0

Checagens de qualidade
 empresa_id |       checagem        | situacao |                           detalhe                            
------------+-----------------------+----------+--------------------------------------------------------------
        101 | bandeira_sem_cadastro | OK       | 0 venda(s) com bandeira fora do cadastro
        101 | datas_inferidas       | AVISO    | 18 venda(s) com data corrigida
        101 | frescor               | OK       | último dado de 2026-09-30 23:59:59, limite de 1 day, 0:00:00
        101 | reconciliacao         | OK       | 30 dia(s) conferem
        102 | bandeira_sem_cadastro | OK       | 0 venda(s) com bandeira fora do cadastro
        102 | datas_inferidas       | OK       | 0 venda(s) com data corrigida
        102 | frescor               | OK       | último dado de 2026-09-30 23:59:59, limite de 1 day, 0:00:00
        102 | reconciliacao         | OK       | 30 dia(s) conferem
        103 | bandeira_sem_cadastro | OK       | 0 venda(s) com bandeira fora do cadastro
        103 | datas_inferidas       | AVISO    | 6 venda(s) com data corrigida
        103 | frescor               | OK       | último dado de 2026-09-30 23:52:32, limite de 1 day, 0:00:00
        103 | reconciliacao         | OK       | 30 dia(s) conferem
        104 | bandeira_sem_cadastro | OK       | 0 venda(s) com bandeira fora do cadastro
        104 | datas_inferidas       | AVISO    | 7 venda(s) com data corrigida
        104 | frescor               | OK       | último dado de 2026-09-30 22:47:02, limite de 1 day, 0:00:00
        104 | reconciliacao         | OK       | 30 dia(s) conferem
        106 | bandeira_sem_cadastro | OK       | 0 venda(s) com bandeira fora do cadastro
        106 | datas_inferidas       | OK       | 0 venda(s) com data corrigida
        106 | frescor               | AVISO    | empresa sem nenhuma venda
        106 | reconciliacao         | OK       | 0 dia(s) conferem

Reconciliacao origem x destino, soma de todos os dias
 empresa_id | dias | dias_ok | qtd_origem | qtd_destino | bruto_origem | bruto_destino 
------------+------+---------+------------+-------------+--------------+---------------
        101 |   30 |      30 |       9000 |        9000 |   1361952.09 |    1361952.09
        102 |   30 |      30 |       4000 |        4000 |    311621.15 |     311621.15
        103 |   30 |      30 |       5000 |        5000 |    965243.11 |     965243.11
        104 |   30 |      30 |       6000 |        6000 |   3072801.17 |    3072801.17
```

</details>

<details>
<summary>Carga incremental, depois do delta</summary>

```
Lote 20261224T191741

Linhas por empresa
 empresa_id | linhas_lidas | linhas_gravadas 
------------+--------------+-----------------
        101 |          938 |             679
        102 |          416 |             298
        103 |          513 |             358
        104 |          622 |             438
        105 |          300 |             300
        106 |            0 |               0

Checagens de qualidade
 empresa_id |       checagem        | situacao |                           detalhe                            
------------+-----------------------+----------+--------------------------------------------------------------
        101 | bandeira_sem_cadastro | OK       | 0 venda(s) com bandeira fora do cadastro
        101 | datas_inferidas       | AVISO    | 18 venda(s) com data corrigida
        101 | frescor               | OK       | último dado de 2026-10-02 23:59:59, limite de 1 day, 0:00:00
        101 | reconciliacao         | OK       | 32 dia(s) conferem
        102 | bandeira_sem_cadastro | OK       | 0 venda(s) com bandeira fora do cadastro
        102 | datas_inferidas       | OK       | 0 venda(s) com data corrigida
        102 | frescor               | OK       | último dado de 2026-10-02 23:54:28, limite de 1 day, 0:00:00
        102 | reconciliacao         | OK       | 32 dia(s) conferem
        103 | bandeira_sem_cadastro | AVISO    | 12 venda(s) com bandeira fora do cadastro
        103 | datas_inferidas       | AVISO    | 6 venda(s) com data corrigida
        103 | frescor               | OK       | último dado de 2026-10-02 22:27:45, limite de 1 day, 0:00:00
        103 | reconciliacao         | OK       | 32 dia(s) conferem
        104 | bandeira_sem_cadastro | OK       | 0 venda(s) com bandeira fora do cadastro
        104 | datas_inferidas       | AVISO    | 7 venda(s) com data corrigida
        104 | frescor               | OK       | último dado de 2026-10-02 23:59:59, limite de 1 day, 0:00:00
        104 | reconciliacao         | OK       | 32 dia(s) conferem
        105 | bandeira_sem_cadastro | OK       | 0 venda(s) com bandeira fora do cadastro
        105 | datas_inferidas       | OK       | 0 venda(s) com data corrigida
        105 | frescor               | OK       | último dado de 2026-10-02 23:59:59, limite de 1 day, 0:00:00
        105 | reconciliacao         | OK       | 2 dia(s) conferem
        106 | bandeira_sem_cadastro | OK       | 0 venda(s) com bandeira fora do cadastro
        106 | datas_inferidas       | OK       | 0 venda(s) com data corrigida
        106 | frescor               | AVISO    | empresa sem nenhuma venda
        106 | reconciliacao         | OK       | 0 dia(s) conferem

Reconciliacao origem x destino, soma de todos os dias
 empresa_id | dias | dias_ok | qtd_origem | qtd_destino | bruto_origem | bruto_destino 
------------+------+---------+------------+-------------+--------------+---------------
        101 |   32 |      32 |       9611 |        9611 |   1454287.58 |    1454287.58
        102 |   32 |      32 |       4275 |        4275 |    333130.12 |     333130.12
        103 |   32 |      32 |       5318 |        5318 |   1028132.12 |    1028132.12
        104 |   32 |      32 |       6379 |        6379 |   3277443.45 |    3277443.45
        105 |    2 |       2 |        300 |         300 |     13127.61 |      13127.61
```

</details>

## Consultas analíticas

Resultados após a carga incremental. As consultas estão em [sql/consultas](sql/consultas) e as saídas originais em [docs/resultados](docs/resultados).

### A. Vendas válidas por empresa e por dia

| Empresa | Dias | Vendas válidas | Valor bruto | Valor líquido |
|---|---:|---:|---:|---:|
| 101 Supermercado Alfa | 32 | 9.486 | 1.435.737,21 | 1.402.055,48 |
| 102 Farmácia Beta | 32 | 4.222 | 329.155,59 | 322.639,56 |
| 103 Rede Gama de Postos | 32 | 5.240 | 1.013.078,89 | 993.241,81 |
| 104 Atacarejo Delta | 32 | 6.277 | 3.222.058,89 | 3.148.252,06 |
| 105 Padaria Épsilon | 2 | 299 | 13.100,04 | 12.792,28 |

<details>
<summary>Ver os 130 dias</summary>

| Empresa | Dia | Vendas válidas | Valor bruto | Valor líquido |
|---|---|---:|---:|---:|
| 101 | 2026-09-01 | 282 | 42.761,24 | 41.720,45 |
| 101 | 2026-09-02 | 257 | 39.855,92 | 38.915,10 |
| 101 | 2026-09-03 | 295 | 48.623,26 | 47.568,58 |
| 101 | 2026-09-04 | 338 | 52.881,71 | 51.600,96 |
| 101 | 2026-09-05 | 347 | 50.561,09 | 49.339,95 |
| 101 | 2026-09-06 | 328 | 51.138,18 | 49.882,40 |
| 101 | 2026-09-07 | 278 | 41.920,15 | 41.007,19 |
| 101 | 2026-09-08 | 245 | 36.507,31 | 35.611,18 |
| 101 | 2026-09-09 | 244 | 37.261,71 | 36.432,77 |
| 101 | 2026-09-10 | 274 | 37.553,09 | 36.679,64 |
| 101 | 2026-09-11 | 314 | 45.220,05 | 44.140,60 |
| 101 | 2026-09-12 | 353 | 54.038,65 | 52.736,88 |
| 101 | 2026-09-13 | 326 | 54.622,48 | 53.309,16 |
| 101 | 2026-09-14 | 267 | 39.316,60 | 38.326,15 |
| 101 | 2026-09-15 | 276 | 38.922,01 | 37.994,54 |
| 101 | 2026-09-16 | 264 | 40.102,40 | 39.212,24 |
| 101 | 2026-09-17 | 283 | 43.852,48 | 42.921,33 |
| 101 | 2026-09-18 | 371 | 60.870,93 | 59.454,21 |
| 101 | 2026-09-19 | 358 | 51.386,88 | 50.169,34 |
| 101 | 2026-09-20 | 309 | 47.578,32 | 46.457,77 |
| 101 | 2026-09-21 | 304 | 44.301,77 | 43.197,96 |
| 101 | 2026-09-22 | 258 | 42.262,20 | 41.320,27 |
| 101 | 2026-09-23 | 262 | 38.428,08 | 37.454,52 |
| 101 | 2026-09-24 | 238 | 38.512,60 | 37.603,87 |
| 101 | 2026-09-25 | 320 | 45.574,25 | 44.510,71 |
| 101 | 2026-09-26 | 349 | 52.214,84 | 50.966,17 |
| 101 | 2026-09-27 | 328 | 47.028,61 | 45.948,02 |
| 101 | 2026-09-28 | 270 | 40.794,12 | 39.870,58 |
| 101 | 2026-09-29 | 284 | 43.830,56 | 42.810,50 |
| 101 | 2026-09-30 | 254 | 35.550,92 | 34.818,26 |
| 101 | 2026-10-01 | 298 | 44.359,18 | 43.357,51 |
| 101 | 2026-10-02 | 312 | 47.905,62 | 46.716,67 |
| 102 | 2026-09-01 | 136 | 11.450,73 | 11.217,95 |
| 102 | 2026-09-02 | 125 | 10.280,62 | 10.063,84 |
| 102 | 2026-09-03 | 130 | 9.619,73 | 9.427,84 |
| 102 | 2026-09-04 | 162 | 11.911,15 | 11.676,93 |
| 102 | 2026-09-05 | 177 | 14.801,82 | 14.525,35 |
| 102 | 2026-09-06 | 155 | 11.442,41 | 11.222,84 |
| 102 | 2026-09-07 | 117 | 9.004,16 | 8.824,31 |
| 102 | 2026-09-08 | 98 | 7.312,09 | 7.174,94 |
| 102 | 2026-09-09 | 117 | 9.365,14 | 9.175,49 |
| 102 | 2026-09-10 | 122 | 9.897,60 | 9.708,60 |
| 102 | 2026-09-11 | 142 | 11.107,18 | 10.881,31 |
| 102 | 2026-09-12 | 137 | 10.120,80 | 9.908,49 |
| 102 | 2026-09-13 | 155 | 12.617,77 | 12.385,38 |
| 102 | 2026-09-14 | 115 | 8.719,89 | 8.544,98 |
| 102 | 2026-09-15 | 130 | 10.143,66 | 9.949,05 |
| 102 | 2026-09-16 | 114 | 8.043,82 | 7.888,19 |
| 102 | 2026-09-17 | 129 | 10.032,50 | 9.831,27 |
| 102 | 2026-09-18 | 141 | 10.729,94 | 10.503,82 |
| 102 | 2026-09-19 | 148 | 10.087,13 | 9.896,06 |
| 102 | 2026-09-20 | 155 | 11.280,59 | 11.056,18 |
| 102 | 2026-09-21 | 107 | 7.559,90 | 7.409,50 |
| 102 | 2026-09-22 | 132 | 11.321,56 | 11.083,34 |
| 102 | 2026-09-23 | 115 | 10.592,03 | 10.374,40 |
| 102 | 2026-09-24 | 109 | 8.069,18 | 7.904,37 |
| 102 | 2026-09-25 | 146 | 11.550,60 | 11.320,58 |
| 102 | 2026-09-26 | 159 | 12.876,73 | 12.611,78 |
| 102 | 2026-09-27 | 151 | 11.368,25 | 11.148,25 |
| 102 | 2026-09-28 | 103 | 9.533,25 | 9.337,45 |
| 102 | 2026-09-29 | 104 | 7.886,23 | 7.738,08 |
| 102 | 2026-09-30 | 117 | 8.909,40 | 8.734,38 |
| 102 | 2026-10-01 | 136 | 10.599,08 | 10.405,55 |
| 102 | 2026-10-02 | 138 | 10.920,65 | 10.709,06 |
| 103 | 2026-09-01 | 151 | 25.624,59 | 25.171,47 |
| 103 | 2026-09-02 | 157 | 29.950,04 | 29.387,39 |
| 103 | 2026-09-03 | 145 | 28.479,72 | 27.889,23 |
| 103 | 2026-09-04 | 188 | 34.525,34 | 33.785,13 |
| 103 | 2026-09-05 | 186 | 34.638,02 | 33.983,35 |
| 103 | 2026-09-06 | 201 | 40.466,53 | 39.638,32 |
| 103 | 2026-09-07 | 141 | 26.472,47 | 25.963,13 |
| 103 | 2026-09-08 | 171 | 29.845,38 | 29.257,44 |
| 103 | 2026-09-09 | 130 | 25.197,98 | 24.698,04 |
| 103 | 2026-09-10 | 149 | 26.501,03 | 25.995,73 |
| 103 | 2026-09-11 | 187 | 38.149,79 | 37.390,38 |
| 103 | 2026-09-12 | 214 | 42.520,82 | 41.660,88 |
| 103 | 2026-09-13 | 192 | 38.514,72 | 37.764,94 |
| 103 | 2026-09-14 | 139 | 27.370,75 | 26.845,04 |
| 103 | 2026-09-15 | 135 | 24.271,12 | 23.823,57 |
| 103 | 2026-09-16 | 152 | 30.754,64 | 30.195,66 |
| 103 | 2026-09-17 | 125 | 26.051,96 | 25.538,95 |
| 103 | 2026-09-18 | 200 | 39.470,37 | 38.657,69 |
| 103 | 2026-09-19 | 200 | 38.469,85 | 37.700,22 |
| 103 | 2026-09-20 | 169 | 32.627,78 | 32.012,74 |
| 103 | 2026-09-21 | 143 | 27.053,39 | 26.488,24 |
| 103 | 2026-09-22 | 144 | 28.052,57 | 27.511,42 |
| 103 | 2026-09-23 | 139 | 26.943,27 | 26.407,06 |
| 103 | 2026-09-24 | 151 | 30.361,46 | 29.758,15 |
| 103 | 2026-09-25 | 182 | 33.600,68 | 32.963,56 |
| 103 | 2026-09-26 | 211 | 40.879,63 | 40.076,07 |
| 103 | 2026-09-27 | 182 | 37.297,01 | 36.586,84 |
| 103 | 2026-09-28 | 129 | 24.425,26 | 23.920,48 |
| 103 | 2026-09-29 | 161 | 30.165,52 | 29.553,82 |
| 103 | 2026-09-30 | 153 | 31.783,70 | 31.184,80 |
| 103 | 2026-10-01 | 159 | 31.279,44 | 30.729,09 |
| 103 | 2026-10-02 | 154 | 31.334,06 | 30.702,98 |
| 104 | 2026-09-01 | 179 | 93.670,47 | 91.557,96 |
| 104 | 2026-09-02 | 163 | 90.812,35 | 88.634,11 |
| 104 | 2026-09-03 | 177 | 88.327,76 | 86.340,61 |
| 104 | 2026-09-04 | 202 | 94.517,34 | 92.352,61 |
| 104 | 2026-09-05 | 224 | 105.176,37 | 102.800,49 |
| 104 | 2026-09-06 | 231 | 114.000,80 | 111.369,58 |
| 104 | 2026-09-07 | 203 | 102.243,03 | 100.032,47 |
| 104 | 2026-09-08 | 182 | 98.438,44 | 96.248,95 |
| 104 | 2026-09-09 | 170 | 85.637,18 | 83.640,74 |
| 104 | 2026-09-10 | 171 | 87.213,56 | 85.214,54 |
| 104 | 2026-09-11 | 235 | 131.344,56 | 128.131,88 |
| 104 | 2026-09-12 | 243 | 133.971,10 | 131.061,91 |
| 104 | 2026-09-13 | 238 | 129.938,10 | 126.863,93 |
| 104 | 2026-09-14 | 172 | 90.439,50 | 88.268,75 |
| 104 | 2026-09-15 | 176 | 87.431,52 | 85.326,36 |
| 104 | 2026-09-16 | 176 | 83.593,02 | 81.754,30 |
| 104 | 2026-09-17 | 173 | 88.986,49 | 86.861,51 |
| 104 | 2026-09-18 | 231 | 119.717,90 | 117.068,35 |
| 104 | 2026-09-19 | 228 | 111.410,60 | 108.820,98 |
| 104 | 2026-09-20 | 226 | 116.674,88 | 114.049,84 |
| 104 | 2026-09-21 | 163 | 79.719,60 | 77.903,49 |
| 104 | 2026-09-22 | 192 | 113.633,16 | 110.963,75 |
| 104 | 2026-09-23 | 172 | 89.669,88 | 87.828,38 |
| 104 | 2026-09-24 | 172 | 82.939,43 | 81.127,02 |
| 104 | 2026-09-25 | 226 | 111.383,15 | 108.791,40 |
| 104 | 2026-09-26 | 228 | 111.106,25 | 108.538,34 |
| 104 | 2026-09-27 | 243 | 125.577,54 | 122.741,75 |
| 104 | 2026-09-28 | 158 | 72.743,01 | 71.176,40 |
| 104 | 2026-09-29 | 167 | 88.052,09 | 86.005,21 |
| 104 | 2026-09-30 | 178 | 87.457,49 | 85.517,12 |
| 104 | 2026-10-01 | 186 | 100.829,01 | 98.497,85 |
| 104 | 2026-10-02 | 192 | 105.403,31 | 102.761,48 |
| 105 | 2026-10-01 | 148 | 6.609,09 | 6.445,68 |
| 105 | 2026-10-02 | 151 | 6.490,95 | 6.346,60 |

</details>

### B. Participação de cada bandeira no valor bruto de setembro/2026

| Empresa | Visa (%) | Mastercard (%) | Elo (%) | Hipercard (%) | American Express (%) |
|---|---:|---:|---:|---:|---:|
| 101 Supermercado Alfa | 40,45 | 37,65 | 16,01 | 3,31 | 2,58 |
| 102 Farmácia Beta | 42,11 | 39,17 | 12,54 | 3,61 | 2,57 |
| 103 Rede Gama de Postos | 41,34 | 39,27 | 13,18 | 3,52 | 2,69 |
| 104 Atacarejo Delta | 40,65 | 39,01 | 14,91 | 3,00 | 2,42 |

<details>
<summary>Ver os valores</summary>

| Empresa | Bandeira | Valor bruto | Participação (%) |
|---|---|---:|---:|
| 101 | Visa | 543.438,83 | 40,45 |
| 101 | Mastercard | 505.778,84 | 37,65 |
| 101 | Elo | 215.106,09 | 16,01 |
| 101 | Hipercard | 44.465,27 | 3,31 |
| 101 | American Express | 34.683,38 | 2,58 |
| 102 | Visa | 129.537,41 | 42,11 |
| 102 | Mastercard | 120.503,80 | 39,17 |
| 102 | Elo | 38.575,48 | 12,54 |
| 102 | Hipercard | 11.110,68 | 3,61 |
| 102 | American Express | 7.908,49 | 2,57 |
| 103 | Visa | 392.884,37 | 41,34 |
| 103 | Mastercard | 373.259,64 | 39,27 |
| 103 | Elo | 125.244,75 | 13,18 |
| 103 | Hipercard | 33.467,98 | 3,52 |
| 103 | American Express | 25.608,65 | 2,69 |
| 104 | Visa | 1.226.060,27 | 40,65 |
| 104 | Mastercard | 1.176.569,39 | 39,01 |
| 104 | Elo | 449.642,72 | 14,91 |
| 104 | Hipercard | 90.596,40 | 3,00 |
| 104 | American Express | 72.957,79 | 2,42 |

</details>

### C. Mudança no valor líquido de setembro/2026 após o delta

| Empresa | Líquido inicial | Líquido após o delta | Diferença | % | Vendas |
|---|---:|---:|---:|---:|---:|
| 101 Supermercado Alfa | 1.319.695,69 | 1.311.981,30 | -7.714,39 | -0,58 | -52 |
| 102 Farmácia Beta | 302.942,71 | 301.524,95 | -1.417,76 | -0,47 | -20 |
| 103 Rede Gama de Postos | 936.925,60 | 931.809,74 | -5.115,86 | -0,55 | -33 |
| 104 Atacarejo Delta | 2.974.545,16 | 2.946.992,73 | -27.552,43 | -0,93 | -45 |

O fato guarda só a versão mais recente de cada venda. Por isso, cada carga grava uma fotografia do líquido por mês em `controle.retrato_mensal`, e a comparação sai dela. A empresa 105 não aparece porque só tem vendas em outubro.

### D. Agenda de recebíveis de outubro/2026

| Empresa | Previsto em outubro/2026 |
|---|---:|
| 101 | 875.178,30 |
| 102 | 186.257,31 |
| 103 | 570.632,90 |
| 104 | 1.916.833,58 |
| 105 | 8.653,99 |
| **Total** | **3.557.556,08** |

<details>
<summary>Ver por data prevista de pagamento</summary>

| Data prevista | 101 | 102 | 103 | 104 | 105 | Total |
|---|---:|---:|---:|---:|---:|---:|
| 2026-10-01 | 43.286,31 | 10.035,26 | 25.855,44 | 91.583,80 | – | 170.760,81 |
| 2026-10-02 | 41.340,62 | 10.991,31 | 31.309,98 | 96.017,66 | 2.251,33 | 181.910,90 |
| 2026-10-03 | 44.530,43 | 10.501,30 | 30.175,88 | 88.005,52 | 2.208,31 | 175.421,44 |
| 2026-10-04 | 31.483,74 | 6.447,66 | 21.814,49 | 56.024,17 | – | 115.770,06 |
| 2026-10-05 | 31.973,71 | 7.119,29 | 15.736,22 | 61.946,29 | – | 116.775,51 |
| 2026-10-06 | 32.593,44 | 5.673,14 | 21.842,22 | 66.318,14 | – | 126.426,94 |
| 2026-10-07 | 22.076,76 | 4.649,73 | 13.583,85 | 52.397,67 | – | 92.708,01 |
| 2026-10-08 | 21.643,53 | 3.844,27 | 15.554,31 | 55.321,03 | – | 96.363,14 |
| 2026-10-09 | 21.535,97 | 5.206,23 | 14.824,67 | 49.653,69 | – | 91.220,56 |
| 2026-10-10 | 20.550,31 | 4.695,55 | 12.753,24 | 49.278,09 | – | 87.277,19 |
| 2026-10-11 | 28.846,28 | 5.860,70 | 22.044,39 | 81.386,98 | – | 138.138,35 |
| 2026-10-12 | 32.873,80 | 5.732,94 | 23.716,90 | 75.130,75 | – | 137.454,39 |
| 2026-10-13 | 35.207,94 | 6.277,42 | 20.784,48 | 79.436,18 | – | 141.706,02 |
| 2026-10-14 | 24.387,99 | 4.749,94 | 13.873,26 | 52.809,74 | – | 95.820,93 |
| 2026-10-15 | 23.962,34 | 5.080,03 | 11.733,55 | 58.249,42 | – | 99.025,34 |
| 2026-10-16 | 23.175,12 | 4.189,22 | 15.640,85 | 43.772,40 | – | 86.777,59 |
| 2026-10-17 | 23.246,80 | 5.769,83 | 13.754,22 | 51.108,52 | – | 93.879,37 |
| 2026-10-18 | 36.424,02 | 6.572,69 | 22.990,16 | 64.511,69 | – | 130.498,56 |
| 2026-10-19 | 30.940,99 | 5.212,73 | 21.606,57 | 63.323,81 | – | 121.084,10 |
| 2026-10-20 | 28.768,14 | 6.391,77 | 17.041,50 | 70.690,45 | – | 122.891,86 |
| 2026-10-21 | 28.566,32 | 4.454,07 | 16.522,91 | 42.803,27 | – | 92.346,57 |
| 2026-10-22 | 23.216,09 | 6.870,82 | 14.878,88 | 66.570,52 | – | 111.536,31 |
| 2026-10-23 | 25.339,85 | 6.378,55 | 13.851,86 | 44.982,39 | – | 90.552,65 |
| 2026-10-24 | 22.394,41 | 4.766,97 | 16.078,30 | 48.151,92 | – | 91.391,60 |
| 2026-10-25 | 27.217,97 | 6.059,63 | 16.649,22 | 63.646,54 | – | 113.573,36 |
| 2026-10-26 | 30.333,94 | 7.191,24 | 23.515,63 | 64.710,46 | – | 125.751,27 |
| 2026-10-27 | 26.443,42 | 5.789,72 | 18.780,01 | 76.219,13 | – | 127.232,28 |
| 2026-10-28 | 23.164,89 | 5.806,64 | 14.130,02 | 38.385,39 | – | 81.486,94 |
| 2026-10-29 | 25.654,72 | 3.616,90 | 18.352,34 | 57.252,07 | – | 104.876,03 |
| 2026-10-30 | 17.899,11 | 5.085,78 | 16.191,42 | 46.868,66 | – | 86.044,97 |
| 2026-10-31 | 26.099,34 | 5.235,98 | 15.046,13 | 60.277,23 | 4.194,35 | 110.853,03 |

</details>

## Premissas

- Venda parcelada é recebida inteira na `data_prevista_pagamento`, porque a origem traz uma única data.
- `atualizado_em` muda em toda inclusão, cancelamento ou ajuste, como diz o dicionário de dados.
- A hora das 6 vendas com data corrigida é desconhecida. Nenhuma consulta do case usa hora.
- A origem não muda entre a extração e a reconciliação de uma mesma execução. Em um sistema ativo, a comparação deveria considerar só dias já fechados.
- As credenciais do repositório são as do enunciado e só abrem bancos locais. O Airflow roda sem login porque a porta só aceita conexões da própria máquina.

## O que faria com mais tempo

- **Alertas:** avisar por e-mail ou chat quando uma tarefa falhar, em vez de depender de alguém olhar a tela.
- **Validar antes de publicar:** reconciliar ainda na staging, para um número errado nem chegar ao fato.
- **Leitura em blocos:** hoje cada empresa é lida inteira na memória, o que não serviria para milhões de linhas.
- **Exclusões na origem:** tratar linhas apagadas, que hoje só aparecem como divergência.
- **Dimensão de loja com histórico (tipo 2)**, se os relatórios precisarem do nome da época.
