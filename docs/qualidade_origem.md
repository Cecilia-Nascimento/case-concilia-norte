# Qualidade dos dados de origem

Análise feita após a carga inicial (24.008 linhas), com `origem/perfil_origem.sql`.

| Problema | Onde | Quantidade | Tratamento |
|---|---|---|---|
| Venda duplicada: mesma `chave_venda`, outro `venda_id` | Empresa 102 | 8 vendas | Manter uma por `chave_venda`: maior `atualizado_em`, depois maior `venda_id` |
| `data_venda` = 1900-01-01 | Empresa 103 | 6 vendas | Usar a data contida na `chave_venda` e marcar como inferida |
| `data_prevista_pagamento` = 1900-01-01 ou 2999-12-31 | Empresas 101 e 104 | 25 vendas, R$ 5.575,03 líquidos | Data da venda + prazo da modalidade, marcada como inferida |
| Tabela sem vendas | Empresa 106 | 0 linhas | Não é erro: gera aviso |
| `bandeira_id` = 6 não existe no cadastro (surgiu no delta) | Empresa 103 | 12 vendas, R$ 2.573,65 brutos | Manter a venda, criar bandeira provisória e gerar aviso |

## Evidências

- A data da chave é igual à `data_venda` em todas as outras 24.002 linhas.
- O prazo é fixo nas 23.977 linhas com datas válidas: débito 1 dia, demais modalidades 30.

## Premissas

- A camada bruta guarda o valor original; a correção acontece só na camada analítica.
- Venda parcelada é recebida inteira na data prevista, porque a origem traz uma única data.
- A hora das 6 vendas corrigidas é desconhecida. Nenhuma consulta pedida usa hora.