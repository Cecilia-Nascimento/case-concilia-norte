-- Resumo da execução mais recente: volumes, checagens e reconciliação.
\pset footer off
SELECT max(lote) AS lote FROM controle.carga \gset

\echo Lote :lote
\echo
\echo Linhas por empresa
SELECT empresa_id, linhas_lidas, linhas_gravadas
FROM controle.carga
WHERE lote = :'lote'
ORDER BY empresa_id;

\echo Checagens de qualidade
SELECT empresa_id, checagem, situacao, detalhe
FROM controle.checagem
WHERE lote = :'lote'
ORDER BY empresa_id, checagem;

\echo Reconciliacao origem x destino, soma de todos os dias
SELECT empresa_id,
       count(*)                          AS dias,
       count(*) FILTER (WHERE confere)   AS dias_ok,
       sum(qtd_origem)                   AS qtd_origem,
       sum(qtd_destino)                  AS qtd_destino,
       sum(bruto_origem)                 AS bruto_origem,
       sum(bruto_destino)                AS bruto_destino
FROM controle.reconciliacao
WHERE lote = :'lote'
GROUP BY empresa_id
ORDER BY empresa_id;
