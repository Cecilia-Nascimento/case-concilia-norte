-- B. Participação de cada bandeira no valor bruto de setembro/2026, por empresa.
SELECT e.empresa_id,
       e.nome_fantasia,
       b.nome             AS bandeira,
       sum(f.valor_bruto) AS valor_bruto,
       round(100 * sum(f.valor_bruto)
             / sum(sum(f.valor_bruto)) OVER (PARTITION BY e.empresa_id), 2) AS participacao_pct
FROM analitico.fato_venda f
JOIN analitico.dim_empresa  e USING (empresa_id)
JOIN analitico.dim_bandeira b USING (bandeira_id)
JOIN analitico.dim_data     d ON d.data = f.data_venda
WHERE f.venda_valida
  AND d.ano_mes = '2026-09'
GROUP BY e.empresa_id, e.nome_fantasia, b.nome
ORDER BY e.empresa_id, participacao_pct DESC;
