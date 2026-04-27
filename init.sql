CREATE TABLE products (
    id VARCHAR(50) PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    total_allocated_stock INT NOT NULL
);

INSERT INTO products (id, name, total_allocated_stock) 
VALUES ('nike_123', 'Classic Nike Shoes', 10000);

CREATE TYPE order_status AS ENUM ('PENDING_PAYMENT', 'COMPLETED', 'EXPIRED');

CREATE TABLE orders (
    id UUID PRIMARY KEY,
    user_id VARCHAR(50) NOT NULL,
    product_id VARCHAR(50) REFERENCES products(id),
    status order_status DEFAULT 'PENDING_PAYMENT',
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_orders_status ON orders(status);