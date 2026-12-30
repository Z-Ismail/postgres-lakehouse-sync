-- The shop: five linked tables that the app reads and writes all day.
CREATE TABLE customers (
  id bigint PRIMARY KEY,
  email text NOT NULL,
  name text NOT NULL,
  marketing_ok boolean NOT NULL,
  updated_at timestamptz NOT NULL
);
CREATE TABLE products (
  id bigint PRIMARY KEY,
  title text NOT NULL,
  price numeric(12,2) NOT NULL,
  stock integer NOT NULL,
  updated_at timestamptz NOT NULL
);
CREATE TABLE orders (
  id bigint PRIMARY KEY,
  customer_id bigint NOT NULL,
  status text NOT NULL,
  total numeric(12,2) NOT NULL,
  notes text,
  updated_at timestamptz NOT NULL
);
CREATE TABLE order_items (
  id bigint PRIMARY KEY,
  order_id bigint NOT NULL,
  product_id bigint NOT NULL,
  quantity integer NOT NULL,
  unit_price numeric(12,2) NOT NULL
);
CREATE INDEX ON order_items (order_id);
CREATE TABLE payments (
  id bigint PRIMARY KEY,
  order_id bigint NOT NULL,
  amount numeric(12,2) NOT NULL,
  state text NOT NULL,
  updated_at timestamptz NOT NULL
);
CREATE INDEX ON payments (order_id);

-- The checker adds a row here to learn how far the copy has got.
CREATE TABLE sync_marker (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE PUBLICATION pgsync FOR TABLE customers, products, orders, order_items, payments, sync_marker;
