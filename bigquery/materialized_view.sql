CREATE MATERIALIZED VIEW stock_market_ds.mv_stock_summary AS
SELECT
    symbol,
    AVG(price) AS avg_price,
    SUM(volume) AS total_volume,
    COUNT(*) AS total_records
FROM stock_market_ds.stock_raw_data
GROUP BY symbol;