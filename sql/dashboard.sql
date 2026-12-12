-- Consultas para montar um dashboard no Databricks SQL (Dashboards > Create dashboard).
-- Troque o sufixo _dev por nada se estiver usando o target prod.

-- 1. Receita e pedidos por dia
SELECT data_pedido, SUM(receita) AS receita, SUM(pedidos) AS pedidos
FROM workspace.gold_vendas_dev.receita_diaria
GROUP BY data_pedido
ORDER BY data_pedido;

-- 2. Top 10 categorias por receita
SELECT categoria, SUM(receita) AS receita, ROUND(SUM(receita) / SUM(pedidos), 2) AS ticket_medio
FROM workspace.gold_vendas_dev.receita_diaria
GROUP BY categoria
ORDER BY receita DESC
LIMIT 10;

-- 3. SLA de entrega por UF (onde a logística dói mais)
SELECT uf_cliente, entregas, dias_medios, dias_p90, pct_atraso
FROM workspace.gold_logistica_dev.sla_por_uf
ORDER BY pct_atraso DESC;

-- 4. Atraso derruba a nota? Comparação no prazo x atrasado
SELECT atrasado, SUM(avaliacoes) AS avaliacoes,
       ROUND(SUM(nota_media * avaliacoes) / SUM(avaliacoes), 2) AS nota_media
FROM workspace.gold_clientes_dev.satisfacao
GROUP BY atrasado;

-- 5. Segmentos de clientes (RFM)
SELECT segmento, COUNT(*) AS clientes, SUM(valor_total) AS valor
FROM workspace.gold_clientes_dev.rfm
GROUP BY segmento;

-- 6. Saúde do pipeline: rejeições por entidade na prata
SELECT entidade,
       SUM(linhas_entrada) AS entrada,
       SUM(linhas_rejeitadas) AS rejeitadas,
       ROUND(100 * SUM(linhas_rejeitadas) / SUM(linhas_entrada), 2) AS pct_rejeicao
FROM workspace.ops_dev.metricas_execucao
WHERE camada = 'silver'
GROUP BY entidade
ORDER BY pct_rejeicao DESC;

-- 7. Últimas verificações de contrato
SELECT verificado_em, dominio, produto, verificacao, ok, detalhe
FROM workspace.ops_dev.verificacoes_contrato
QUALIFY verificado_em = MAX(verificado_em) OVER ()
ORDER BY ok, dominio, produto;

-- 8. Por que um registro foi para a quarentena?
SELECT explode(_failed_rules) AS regra, COUNT(*) AS linhas
FROM workspace.ops_dev.quarentena_orders
GROUP BY regra;
