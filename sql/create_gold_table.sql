CREATE TABLE IF NOT EXISTS gold_vendas_resumo AS
SELECT
    DATE_PART('year', data_venda::date) AS ano_venda,
    DATE_PART('month', data_venda::date) AS mes_venda,
    regiao,
    SUM(preco_unitario * quantidade) AS receita_total,
    COUNT(DISTINCT id_venda) AS total_vendas
FROM
    silver_vendas
GROUP BY
    ano_venda,
    mes_venda,
    regiao;