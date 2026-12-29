-- Manual migration, not executed by application startup.
-- Run the preflight against the intended schema first; STOP if it returns rows.
SELECT user_id, voucher_id, COUNT(*) AS duplicate_count
FROM tb_voucher_order
GROUP BY user_id, voucher_id
HAVING COUNT(*) > 1;

-- Unique index creation itself fails on duplicates (including rows inserted after preflight).
-- Do not use mysql --force or delete duplicate records to make this pass.
ALTER TABLE tb_voucher_order ADD CONSTRAINT uk_voucher_order_user_voucher UNIQUE (user_id, voucher_id);
