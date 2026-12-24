-- D. Agenda de recebíveis: líquido previsto por data de pagamento, por empresa, em outubro/2026.
SELECT f.data_prevista_pagamento,
       e.empresa_id,
       e.nome_fantasia,
       count(*)             AS vendas,
       sum(f.valor_liquido) AS valor_previsto
FROM analitico.fato_venda f
JOIN analitico.dim_empresa e USING (empresa_id)
JOIN analitico.dim_data    d ON d.data = f.data_prevista_pagamento
WHERE f.venda_valida
  AND d.ano_mes = '2026-10'
GROUP BY f.data_prevista_pagamento, e.empresa_id, e.nome_fantasia
ORDER BY f.data_prevista_pagamento, e.empresa_id;
