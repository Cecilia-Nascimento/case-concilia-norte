-- A. Por empresa e por dia: quantidade de vendas válidas, valor bruto e valor líquido.
SELECT e.empresa_id,
       e.nome_fantasia,
       f.data_venda,
       count(*)             AS vendas_validas,
       sum(f.valor_bruto)   AS valor_bruto,
       sum(f.valor_liquido) AS valor_liquido
FROM analitico.fato_venda f
JOIN analitico.dim_empresa e USING (empresa_id)
WHERE f.venda_valida
GROUP BY e.empresa_id, e.nome_fantasia, f.data_venda
ORDER BY e.empresa_id, f.data_venda;
