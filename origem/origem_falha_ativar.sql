-- Case técnico · Engenheiro de Dados Pleno · dados 100% fictícios (Concilia Norte)
-- Simula falha: o usuário do pipeline perde a leitura da tabela da empresa 103.
-- Desfazer com origem_falha_reverter.sql.

REVOKE SELECT ON origem.vendas_empresa_103 FROM leitor_pipeline;
