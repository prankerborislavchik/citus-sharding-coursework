ALTER TABLE __SCHEMA__.customers ADD CONSTRAINT customers_store_fk FOREIGN KEY (store_id) REFERENCES __SCHEMA__.stores(store_id);
ALTER TABLE __SCHEMA__.products ADD CONSTRAINT products_store_fk FOREIGN KEY (store_id) REFERENCES __SCHEMA__.stores(store_id);
ALTER TABLE __SCHEMA__.products ADD CONSTRAINT products_category_fk FOREIGN KEY (category) REFERENCES __SCHEMA__.product_categories(code);
ALTER TABLE __SCHEMA__.orders ADD CONSTRAINT orders_store_fk FOREIGN KEY (store_id) REFERENCES __SCHEMA__.stores(store_id);
ALTER TABLE __SCHEMA__.orders ADD CONSTRAINT orders_customer_fk FOREIGN KEY (store_id, customer_id) REFERENCES __SCHEMA__.customers(store_id, customer_id);
ALTER TABLE __SCHEMA__.orders ADD CONSTRAINT orders_status_fk FOREIGN KEY (status) REFERENCES __SCHEMA__.order_statuses(code);
ALTER TABLE __SCHEMA__.order_items ADD CONSTRAINT items_order_fk FOREIGN KEY (store_id, order_id) REFERENCES __SCHEMA__.orders(store_id, order_id);
ALTER TABLE __SCHEMA__.order_items ADD CONSTRAINT items_product_fk FOREIGN KEY (store_id, product_id) REFERENCES __SCHEMA__.products(store_id, product_id);
