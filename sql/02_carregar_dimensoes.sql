-- Entrada: tabelas temporárias stg_empresa, stg_loja, stg_bandeira e stg_modalidade.
-- Cadastro novo entra; cadastro alterado é atualizado (dimensão tipo 1).

INSERT INTO analitico.dim_empresa (empresa_id, nome_fantasia, segmento, ativa)
SELECT empresa_id, nome_fantasia, segmento, ativa
FROM stg_empresa
ON CONFLICT (empresa_id) DO UPDATE
SET nome_fantasia = EXCLUDED.nome_fantasia,
    segmento      = EXCLUDED.segmento,
    ativa         = EXCLUDED.ativa;

INSERT INTO analitico.dim_loja (loja_id, empresa_id, nome, cidade, uf)
SELECT loja_id, empresa_id, nome, cidade, uf
FROM stg_loja
ON CONFLICT (loja_id) DO UPDATE
SET empresa_id = EXCLUDED.empresa_id,
    nome       = EXCLUDED.nome,
    cidade     = EXCLUDED.cidade,
    uf         = EXCLUDED.uf;

INSERT INTO analitico.dim_bandeira (bandeira_id, codigo, nome, cadastrada)
SELECT bandeira_id, codigo, nome, true
FROM stg_bandeira
ON CONFLICT (bandeira_id) DO UPDATE
SET codigo     = EXCLUDED.codigo,
    nome       = EXCLUDED.nome,
    cadastrada = true;

-- Prazos medidos na origem (docs/qualidade_origem.md).
-- Modalidade desconhecida fica sem prazo: melhor falhar do que inventar uma data.
INSERT INTO analitico.dim_modalidade (modalidade_id, codigo, descricao, prazo_pagamento_dias)
SELECT modalidade_id,
       codigo,
       descricao,
       CASE
         WHEN codigo = 'DEBITO' THEN 1
         WHEN codigo IN ('CREDITO_VISTA', 'CREDITO_PARCELADO', 'VOUCHER') THEN 30
       END
FROM stg_modalidade
ON CONFLICT (modalidade_id) DO UPDATE
SET codigo               = EXCLUDED.codigo,
    descricao            = EXCLUDED.descricao,
    prazo_pagamento_dias = EXCLUDED.prazo_pagamento_dias;
