-- Camada analítica: modelo estrela. Pode ser executado mais de uma vez.
CREATE SCHEMA IF NOT EXISTS analitico;

CREATE TABLE IF NOT EXISTS analitico.dim_empresa (
  empresa_id    integer PRIMARY KEY,
  nome_fantasia text    NOT NULL,
  segmento      text    NOT NULL,
  ativa         boolean NOT NULL
);

CREATE TABLE IF NOT EXISTS analitico.dim_loja (
  loja_id    integer PRIMARY KEY,
  empresa_id integer NOT NULL REFERENCES analitico.dim_empresa,
  nome       text    NOT NULL,
  cidade     text    NOT NULL,
  uf         char(2) NOT NULL
);

CREATE TABLE IF NOT EXISTS analitico.dim_bandeira (
  bandeira_id smallint PRIMARY KEY,
  codigo      text     NOT NULL,
  nome        text     NOT NULL,
  cadastrada  boolean  NOT NULL DEFAULT true  -- false: usada em venda, ausente no cadastro
);

CREATE TABLE IF NOT EXISTS analitico.dim_modalidade (
  modalidade_id        smallint PRIMARY KEY,
  codigo               text     NOT NULL,
  descricao            text     NOT NULL,
  prazo_pagamento_dias smallint               -- usado para corrigir datas de pagamento inválidas
);

CREATE TABLE IF NOT EXISTS analitico.dim_data (
  data       date     PRIMARY KEY,
  ano        smallint NOT NULL,
  mes        smallint NOT NULL,
  dia        smallint NOT NULL,
  dia_semana smallint NOT NULL,               -- 1 = segunda, 7 = domingo
  ano_mes    char(7)  NOT NULL
);

INSERT INTO analitico.dim_data
SELECT d::date,
       extract(year   FROM d),
       extract(month  FROM d),
       extract(day    FROM d),
       extract(isodow FROM d),
       to_char(d, 'YYYY-MM')
FROM generate_series(DATE '2026-01-01', DATE '2030-12-31', INTERVAL '1 day') AS d
ON CONFLICT (data) DO NOTHING;

CREATE TABLE IF NOT EXISTS analitico.fato_venda (
  chave_venda             varchar(60)   PRIMARY KEY,   -- grão: uma linha por venda
  venda_id                bigint        NOT NULL,
  empresa_id              integer       NOT NULL REFERENCES analitico.dim_empresa,
  loja_id                 integer       NOT NULL REFERENCES analitico.dim_loja,
  bandeira_id             smallint      NOT NULL REFERENCES analitico.dim_bandeira,
  modalidade_id           smallint      NOT NULL REFERENCES analitico.dim_modalidade,
  nsu                     varchar(12)   NOT NULL,
  data_venda              date          NOT NULL REFERENCES analitico.dim_data,
  hora_venda              time,                        -- nula quando a data foi inferida
  data_prevista_pagamento date          NOT NULL REFERENCES analitico.dim_data,
  valor_bruto             numeric(14,2) NOT NULL,
  taxa_mdr_pct            numeric(5,2)  NOT NULL,
  valor_liquido           numeric(14,2) NOT NULL,
  qtd_parcelas            smallint      NOT NULL,
  status                  varchar(12)   NOT NULL CHECK (status IN ('APROVADA', 'AJUSTADA', 'CANCELADA')),
  venda_valida            boolean       GENERATED ALWAYS AS (status <> 'CANCELADA') STORED,
  data_venda_inferida     boolean       NOT NULL,
  data_pagamento_inferida boolean       NOT NULL,
  atualizado_em           timestamp     NOT NULL,      -- da origem
  carregado_em            timestamptz   NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS ix_fato_empresa_data_venda
  ON analitico.fato_venda (empresa_id, data_venda);
CREATE INDEX IF NOT EXISTS ix_fato_empresa_data_pagamento
  ON analitico.fato_venda (empresa_id, data_prevista_pagamento);

-- Controle das cargas: uma linha por lote e empresa, gravada junto com os dados.
CREATE SCHEMA IF NOT EXISTS controle;

CREATE TABLE IF NOT EXISTS controle.carga (
  lote                varchar(15) NOT NULL,             -- AAAAMMDDTHHMMSS
  empresa_id          integer     NOT NULL,
  maior_atualizado_em timestamp,                        -- nulo quando o lote veio vazio
  linhas_lidas        integer     NOT NULL,
  linhas_gravadas     integer     NOT NULL,
  carregado_em        timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (lote, empresa_id)
);

-- Totais por empresa e dia, na origem e no destino, a cada lote.
CREATE TABLE IF NOT EXISTS controle.reconciliacao (
  lote                varchar(15)   NOT NULL,
  empresa_id          integer       NOT NULL,
  dia                 date          NOT NULL,
  qtd_origem          integer       NOT NULL,
  qtd_destino         integer       NOT NULL,
  bruto_origem        numeric(16,2) NOT NULL,
  bruto_destino       numeric(16,2) NOT NULL,
  qtd_valida_origem   integer       NOT NULL,
  qtd_valida_destino  integer       NOT NULL,
  confere             boolean       NOT NULL,
  PRIMARY KEY (lote, empresa_id, dia)
);

-- Resumo das checagens: OK, AVISO (registra e segue) ou ERRO (a tarefa falha).
CREATE TABLE IF NOT EXISTS controle.checagem (
  lote         varchar(15) NOT NULL,
  empresa_id   integer     NOT NULL,
  checagem     text        NOT NULL,
  situacao     text        NOT NULL CHECK (situacao IN ('OK', 'AVISO', 'ERRO')),
  detalhe      text        NOT NULL,
  executada_em timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (lote, empresa_id, checagem)
);

-- Fotografia do líquido por mês ao fim de cada lote. Permite comparar uma carga com a outra.
CREATE TABLE IF NOT EXISTS controle.retrato_mensal (
  lote           varchar(15)   NOT NULL,
  empresa_id     integer       NOT NULL,
  ano_mes        char(7)       NOT NULL,
  vendas_validas integer       NOT NULL,
  valor_liquido  numeric(16,2) NOT NULL,
  PRIMARY KEY (lote, empresa_id, ano_mes)
);
