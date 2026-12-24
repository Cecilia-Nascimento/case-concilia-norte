-- C. Quanto o valor líquido de setembro/2026 mudou entre a carga inicial e a incremental.
-- Usa a fotografia gravada em cada lote: a primeira é a carga inicial, a última é a atual.
WITH fotografias AS (
  SELECT empresa_id,
         vendas_validas,
         valor_liquido,
         row_number() OVER (PARTITION BY empresa_id ORDER BY lote)      AS da_primeira,
         row_number() OVER (PARTITION BY empresa_id ORDER BY lote DESC) AS da_ultima
  FROM controle.retrato_mensal
  WHERE ano_mes = '2026-09'
)
SELECT e.empresa_id,
       e.nome_fantasia,
       antes.valor_liquido                         AS liquido_inicial,
       depois.valor_liquido                        AS liquido_incremental,
       depois.valor_liquido - antes.valor_liquido  AS diferenca,
       round(100 * (depois.valor_liquido - antes.valor_liquido) / antes.valor_liquido, 2) AS diferenca_pct,
       depois.vendas_validas - antes.vendas_validas AS diferenca_vendas
FROM fotografias antes
JOIN fotografias depois ON depois.empresa_id = antes.empresa_id AND depois.da_ultima = 1
JOIN analitico.dim_empresa e ON e.empresa_id = antes.empresa_id
WHERE antes.da_primeira = 1
ORDER BY e.empresa_id;
