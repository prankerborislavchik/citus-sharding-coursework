-- Applied independently to baseline and shop; no shared sequence/default/FK.
CREATE SCHEMA __SCHEMA__;
COMMENT ON SCHEMA __SCHEMA__ IS 'coursework-citus-shop/v1';
CREATE TABLE __SCHEMA__.order_statuses (
    code text PRIMARY KEY,
    label text NOT NULL
);
CREATE TABLE __SCHEMA__.product_categories (
    code text PRIMARY KEY,
    label text NOT NULL
);
CREATE TABLE __SCHEMA__.stores (
    store_id integer PRIMARY KEY CHECK (store_id > 0),
    name text NOT NULL CHECK (length(name) > 0)
);
CREATE TABLE __SCHEMA__.customers (
    store_id integer NOT NULL,
    customer_id bigint NOT NULL CHECK (customer_id > 0),
    name text NOT NULL CHECK (length(name) > 0),
    PRIMARY KEY (store_id, customer_id)
);
CREATE TABLE __SCHEMA__.products (
    store_id integer NOT NULL,
    product_id bigint NOT NULL CHECK (product_id > 0),
    title text NOT NULL CHECK (length(title) > 0),
    category text NOT NULL,
    unit_price numeric(12,2) NOT NULL CHECK (unit_price > 0),
    description text NOT NULL,
    PRIMARY KEY (store_id, product_id)
);
CREATE TABLE __SCHEMA__.orders (
    store_id integer NOT NULL,
    order_id uuid NOT NULL,
    customer_id bigint NOT NULL,
    status text NOT NULL,
    created_at timestamptz NOT NULL,
    PRIMARY KEY (store_id, order_id)
);
CREATE TABLE __SCHEMA__.order_items (
    store_id integer NOT NULL,
    order_id uuid NOT NULL,
    line_no smallint NOT NULL CHECK (line_no BETWEEN 1 AND 100),
    product_id bigint NOT NULL,
    title text NOT NULL CHECK (length(title) > 0),
    quantity integer NOT NULL CHECK (quantity BETWEEN 1 AND 1000),
    unit_price numeric(12,2) NOT NULL CHECK (unit_price > 0),
    PRIMARY KEY (store_id, order_id, line_no),
    UNIQUE (store_id, order_id, product_id)
);
CREATE INDEX ON __SCHEMA__.orders (store_id, created_at DESC, order_id);
CREATE INDEX ON __SCHEMA__.orders (store_id, customer_id);
CREATE INDEX ON __SCHEMA__.products (store_id, category, product_id);
