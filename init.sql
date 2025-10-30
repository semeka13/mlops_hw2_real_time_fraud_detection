CREATE TABLE IF NOT EXISTS transactions_scores (
    id SERIAL PRIMARY KEY,
    transaction_id VARCHAR(255) UNIQUE NOT NULL,
    score FLOAT NOT NULL,
    fraud_flag INTEGER NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_fraud_flag ON transactions_scores(fraud_flag);
CREATE INDEX IF NOT EXISTS idx_created_at ON transactions_scores(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_fraud_created ON transactions_scores(fraud_flag, created_at DESC);

SELECT 'Database initialized successfully' AS status;


