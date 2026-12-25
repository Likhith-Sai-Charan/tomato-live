CREATE TABLE IF NOT EXISTS actors(id UUID PRIMARY KEY, role VARCHAR(20) NOT NULL, token_name VARCHAR(100), capacity INT NOT NULL DEFAULT 2, active BOOLEAN NOT NULL DEFAULT TRUE, lat DOUBLE PRECISION, lng DOUBLE PRECISION, last_seen TIMESTAMPTZ, created_at TIMESTAMPTZ DEFAULT now());
CREATE TABLE IF NOT EXISTS orders(id UUID PRIMARY KEY, customer_id UUID NOT NULL REFERENCES actors(id), restaurant_id UUID NOT NULL REFERENCES actors(id), status VARCHAR(30) NOT NULL, total NUMERIC(12,2) NOT NULL CHECK(total > 0), delivery_lat DOUBLE PRECISION NOT NULL, delivery_lng DOUBLE PRECISION NOT NULL, rider_id UUID REFERENCES actors(id), created_at TIMESTAMPTZ DEFAULT now(), updated_at TIMESTAMPTZ DEFAULT now(), paid BOOLEAN NOT NULL DEFAULT FALSE, delay_reason TEXT);
CREATE TABLE IF NOT EXISTS idempotency(key VARCHAR(200) PRIMARY KEY, order_id UUID NOT NULL REFERENCES orders(id));
CREATE TABLE IF NOT EXISTS offers(id UUID PRIMARY KEY, order_id UUID NOT NULL REFERENCES orders(id), rider_id UUID NOT NULL REFERENCES actors(id), status VARCHAR(20) NOT NULL, expires_at TIMESTAMPTZ NOT NULL, created_at TIMESTAMPTZ DEFAULT now(), UNIQUE(order_id,rider_id));
CREATE TABLE IF NOT EXISTS webhook_events(id VARCHAR(200) PRIMARY KEY, received_at TIMESTAMPTZ DEFAULT now());
CREATE INDEX IF NOT EXISTS idx_orders_status ON orders(status);
CREATE INDEX IF NOT EXISTS idx_offers_rider_status ON offers(rider_id,status);
CREATE INDEX IF NOT EXISTS idx_actors_rider ON actors(role,active,last_seen);
