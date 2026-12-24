-- Entrada: tabela temporária stg_vendas, com um lote de uma empresa.

-- Bandeira usada em venda e ausente no cadastro: cria um registro provisório,
-- para a venda não ser perdida nem descartada em um JOIN.
INSERT INTO analitico.dim_bandeira (bandeira_id, codigo, nome, cadastrada)
SELECT DISTINCT bandeira_id, 'NAO_CADASTRADA', 'Não cadastrada (' || bandeira_id || ')', false
FROM stg_vendas
ON CONFLICT (bandeira_id) DO NOTHING;

WITH sem_duplicatas AS (
  -- DISTINCT ON mantém a primeira linha de cada chave, na ordem do ORDER BY.
  SELECT DISTINCT ON (chave_venda) *
  FROM stg_vendas
  ORDER BY chave_venda, atualizado_em DESC, venda_id DESC
),
venda_corrigida AS (
  SELECT s.*,
         invalida AS data_venda_inferida,
         CASE WHEN invalida
              THEN to_date(split_part(chave_venda, '-', 4), 'YYYYMMDD')
              ELSE data_venda::date
         END AS dia_venda
  FROM sem_duplicatas s
  -- Uma venda não pode ser anterior a 2000 nem posterior à própria atualização.
  CROSS JOIN LATERAL (
    SELECT data_venda < DATE '2000-01-01' OR data_venda > atualizado_em AS invalida
  ) AS regra
),
pagamento_corrigido AS (
  SELECT v.*,
         -- Pagamento antes da venda ou mais de 2 anos depois dela é inválido.
         data_prevista_pagamento < dia_venda
           OR data_prevista_pagamento > dia_venda + 730 AS data_pagamento_inferida
  FROM venda_corrigida v
)
INSERT INTO analitico.fato_venda AS f (
  chave_venda, venda_id, empresa_id, loja_id, bandeira_id, modalidade_id, nsu,
  data_venda, hora_venda, data_prevista_pagamento,
  valor_bruto, taxa_mdr_pct, valor_liquido, qtd_parcelas, status,
  data_venda_inferida, data_pagamento_inferida, atualizado_em
)
SELECT p.chave_venda, p.venda_id, p.empresa_id, p.loja_id, p.bandeira_id, p.modalidade_id, p.nsu,
       p.dia_venda,
       CASE WHEN NOT p.data_venda_inferida THEN p.data_venda::time END,
       CASE WHEN p.data_pagamento_inferida
            THEN p.dia_venda + m.prazo_pagamento_dias
            ELSE p.data_prevista_pagamento
       END,
       p.valor_bruto, p.taxa_mdr_pct, p.valor_liquido, p.qtd_parcelas, p.status,
       p.data_venda_inferida, p.data_pagamento_inferida, p.atualizado_em
FROM pagamento_corrigido p
LEFT JOIN analitico.dim_modalidade m USING (modalidade_id)
ON CONFLICT (chave_venda) DO UPDATE
SET venda_id                = EXCLUDED.venda_id,
    empresa_id              = EXCLUDED.empresa_id,
    loja_id                 = EXCLUDED.loja_id,
    bandeira_id             = EXCLUDED.bandeira_id,
    modalidade_id           = EXCLUDED.modalidade_id,
    nsu                     = EXCLUDED.nsu,
    data_venda              = EXCLUDED.data_venda,
    hora_venda              = EXCLUDED.hora_venda,
    data_prevista_pagamento = EXCLUDED.data_prevista_pagamento,
    valor_bruto             = EXCLUDED.valor_bruto,
    taxa_mdr_pct            = EXCLUDED.taxa_mdr_pct,
    valor_liquido           = EXCLUDED.valor_liquido,
    qtd_parcelas            = EXCLUDED.qtd_parcelas,
    status                  = EXCLUDED.status,
    data_venda_inferida     = EXCLUDED.data_venda_inferida,
    data_pagamento_inferida = EXCLUDED.data_pagamento_inferida,
    atualizado_em           = EXCLUDED.atualizado_em,
    carregado_em            = now()
-- Um lote antigo nunca sobrescreve uma versão mais nova, e linha igual não é regravada.
WHERE EXCLUDED.atualizado_em >= f.atualizado_em
  AND (EXCLUDED.venda_id, EXCLUDED.empresa_id, EXCLUDED.loja_id, EXCLUDED.bandeira_id,
       EXCLUDED.modalidade_id, EXCLUDED.nsu, EXCLUDED.data_venda, EXCLUDED.hora_venda,
       EXCLUDED.data_prevista_pagamento, EXCLUDED.valor_bruto, EXCLUDED.taxa_mdr_pct,
       EXCLUDED.valor_liquido, EXCLUDED.qtd_parcelas, EXCLUDED.status,
       EXCLUDED.data_venda_inferida, EXCLUDED.data_pagamento_inferida, EXCLUDED.atualizado_em)
      IS DISTINCT FROM
      (f.venda_id, f.empresa_id, f.loja_id, f.bandeira_id,
       f.modalidade_id, f.nsu, f.data_venda, f.hora_venda,
       f.data_prevista_pagamento, f.valor_bruto, f.taxa_mdr_pct,
       f.valor_liquido, f.qtd_parcelas, f.status,
       f.data_venda_inferida, f.data_pagamento_inferida, f.atualizado_em);
