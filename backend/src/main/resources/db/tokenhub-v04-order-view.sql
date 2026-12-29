-- Apply manually only to the selected V0.4 schema. Historical records are not rewritten.
ALTER TABLE tb_voucher_order
    ADD COLUMN package_name VARCHAR(255) NULL,
    ADD COLUMN amount_cents BIGINT UNSIGNED NULL,
    ADD INDEX ix_voucher_order_owner_created (user_id, create_time DESC, id DESC);
