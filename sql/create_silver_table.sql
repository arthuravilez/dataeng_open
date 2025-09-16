CREATE TABLE IF NOT EXISTS silver_vendas AS
SELECT
    id_venda,
    id_produto,
    data_venda,
    preco_unitario,
    quantidade,
    regiao
FROM
    raw_vendas
WHERE
    quantidade IS NOT NULL AND quantidade > 0;