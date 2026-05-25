CREATE TABLE stock_market_ds.stock_raw_data (
    symbol STRING,
    price FLOAT64,
    volume INT64,
    event_time TIMESTAMP,
    source STRING
)
PARTITION BY DATE(event_time)
CLUSTER BY symbol;