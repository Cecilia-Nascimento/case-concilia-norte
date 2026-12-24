-- Perfil da origem (somente leitura). Rodar após a carga inicial e de novo após o delta.
-- Antes de olhar cada resultado, tente responder a pergunta do comentário.

-- 1. Quantas linhas e quantas vendas distintas existem por tabela? Os dois números batem?
SELECT tableoid::regclass AS tabela,
       count(*) AS linhas,
       count(DISTINCT chave_venda) AS vendas_distintas,
       min(data_venda) AS primeira_venda,
       max(data_venda) AS ultima_venda,
       max(atualizado_em) AS ultima_alteracao
FROM origem.vendas
GROUP BY 1 ORDER BY 1;

-- 2. Toda empresa cadastrada tem venda? O que o pipeline deve fazer com uma tabela vazia?
SELECT e.empresa_id, e.nome_fantasia, count(v.venda_id) AS linhas
FROM origem.empresa e
LEFT JOIN origem.vendas v USING (empresa_id)
GROUP BY 1, 2 ORDER BY 1;

-- 3. Nas chaves repetidas, o que muda entre as cópias? Qual coluna serve de desempate?
SELECT chave_venda,
       array_agg(venda_id      ORDER BY venda_id) AS ids,
       array_agg(valor_bruto   ORDER BY venda_id) AS valores,
       array_agg(status        ORDER BY venda_id) AS status,
       array_agg(atualizado_em ORDER BY venda_id) AS atualizado_em
FROM origem.vendas
GROUP BY 1 HAVING count(*) > 1 ORDER BY 1;

-- 4. Que datas de venda são impossíveis? A data correta existe em outra coluna?
SELECT venda_id, chave_venda, data_venda, atualizado_em, valor_bruto
FROM origem.vendas
WHERE data_venda < DATE '2026-09-01'
ORDER BY venda_id;

-- 5. A data embutida na chave é confiável? Em quantas linhas ela diverge de data_venda?
SELECT count(*) AS linhas,
       count(*) FILTER (WHERE split_part(chave_venda, '-', 4) <> to_char(data_venda, 'YYYYMMDD')) AS divergentes
FROM origem.vendas;

-- 6. Que datas previstas de pagamento são impossíveis, e quanto dinheiro está nelas?
SELECT empresa_id, data_prevista_pagamento, count(*) AS linhas, sum(valor_liquido) AS liquido
FROM origem.vendas
WHERE data_prevista_pagamento NOT BETWEEN DATE '2026-09-01' AND DATE '2027-12-31'
GROUP BY 1, 2 ORDER BY 1, 2;

-- 7. Nas linhas boas, existe um prazo fixo de pagamento por modalidade?
SELECT m.codigo, v.data_prevista_pagamento - v.data_venda::date AS prazo_dias, count(*) AS linhas
FROM origem.vendas v
JOIN origem.modalidade m USING (modalidade_id)
WHERE v.data_venda >= DATE '2026-09-01'
  AND v.data_prevista_pagamento BETWEEN DATE '2026-09-01' AND DATE '2027-12-31'
GROUP BY 1, 2 ORDER BY 1, 2;

-- 8. Existe venda apontando para cadastro inexistente? (compare antes e depois do delta)
SELECT v.empresa_id, v.bandeira_id, count(*) AS linhas, sum(v.valor_bruto) AS bruto
FROM origem.vendas v
LEFT JOIN origem.bandeira b USING (bandeira_id)
WHERE b.bandeira_id IS NULL
GROUP BY 1, 2;

-- 9. O valor líquido fecha com bruto e taxa? (esperado: zero linhas)
SELECT count(*) AS linhas_com_erro
FROM origem.vendas
WHERE abs(valor_liquido - round(valor_bruto * (1 - taxa_mdr_pct / 100), 2)) > 0.01;

-- 10. Como descobrir as tabelas? Rode como leitor_pipeline antes e depois de
--     origem_falha_ativar.sql e compare as duas listas.
SELECT 'information_schema' AS via, string_agg(table_name, ', ' ORDER BY table_name) AS tabelas
FROM information_schema.tables
WHERE table_schema = 'origem' AND table_name LIKE 'vendas\_empresa\_%'
UNION ALL
SELECT 'pg_inherits', string_agg(c.relname, ', ' ORDER BY c.relname)
FROM pg_inherits i
JOIN pg_class c ON c.oid = i.inhrelid
WHERE i.inhparent = 'origem.vendas'::regclass;
