CREATE TABLE stock_market_ds.stock_analytics (
    symbol STRING,
    avg_price FLOAT64,
    total_volume INT64,
    window_start TIMESTAMP,
    window_end TIMESTAMP
)
PARTITION BY DATE(window_start)
CLUSTER BY symbol;