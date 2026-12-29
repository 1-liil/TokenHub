-- Apply once on the designated V0.6 schema, with order consumers stopped.
ALTER TABLE token_order MODIFY status ENUM('UNPAID','MOCK_SETTLED') NOT NULL DEFAULT 'UNPAID',
 ADD COLUMN model_id BIGINT NULL, ADD COLUMN settled_at TIMESTAMP NULL,
 ADD CONSTRAINT fk_token_order_model FOREIGN KEY(model_id) REFERENCES model_service(id);
-- Conservative backfill: agreement on the package relationship AND the published provider/model keys.
UPDATE token_order o JOIN token_package k ON k.id=o.package_id JOIN model_service m ON m.id=k.model_id
 JOIN model_provider p ON p.id=m.provider_id SET o.model_id=m.id
 WHERE o.model_id IS NULL AND BINARY o.model_key=BINARY m.model_key AND BINARY o.provider_code=BINARY p.code;
ALTER TABLE seckill_activity ADD COLUMN snapshot_model_id BIGINT NULL,
 ADD CONSTRAINT fk_activity_snapshot_model FOREIGN KEY(snapshot_model_id) REFERENCES model_service(id);
UPDATE seckill_activity a JOIN token_package k ON k.id=a.package_id JOIN model_service m ON m.id=k.model_id
 JOIN model_provider p ON p.id=m.provider_id SET a.snapshot_model_id=m.id WHERE a.status<>'DRAFT'
 AND BINARY a.snapshot_model_key=BINARY m.model_key AND BINARY a.snapshot_provider_code=BINARY p.code;
CREATE TABLE token_account (
 user_id BIGINT UNSIGNED NOT NULL, model_id BIGINT NOT NULL,
 balance BIGINT NOT NULL DEFAULT 0, frozen BIGINT NOT NULL DEFAULT 0,
 updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
 PRIMARY KEY(user_id,model_id), CHECK(balance BETWEEN 0 AND 9000000000000000),
 CHECK(frozen BETWEEN 0 AND 9000000000000000), CHECK(balance <= 9000000000000000 - frozen),
 FOREIGN KEY(user_id) REFERENCES tb_user(id), FOREIGN KEY(model_id) REFERENCES model_service(id)
) ENGINE=InnoDB;
CREATE TABLE token_mock_payment (
 order_id BIGINT PRIMARY KEY, amount_cents BIGINT NOT NULL CHECK(amount_cents BETWEEN 0 AND 1000000000),
 created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP, FOREIGN KEY(order_id) REFERENCES token_order(id)
) ENGINE=InnoDB;
CREATE TABLE token_transaction (
 id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY, user_id BIGINT UNSIGNED NOT NULL, model_id BIGINT NOT NULL,
 business_type ENUM('MOCK_ORDER_GRANT') NOT NULL, business_id BIGINT NOT NULL,
 delta BIGINT NOT NULL CHECK(delta BETWEEN 1 AND 1000000000000), before_balance BIGINT NOT NULL, after_balance BIGINT NOT NULL,
 created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
 CHECK(before_balance>=0 AND after_balance<=9000000000000000 AND after_balance=before_balance+delta),
 UNIQUE KEY uq_grant(business_type,business_id), KEY ix_account_history(user_id,model_id,id), KEY ix_user_history(user_id,id),
 FOREIGN KEY(user_id,model_id) REFERENCES token_account(user_id,model_id), FOREIGN KEY(business_id) REFERENCES token_order(id)
) ENGINE=InnoDB;
CREATE TABLE token_order_decision (
 order_id BIGINT PRIMARY KEY, user_id BIGINT UNSIGNED NOT NULL, activity_id BIGINT NOT NULL, activity_version INT NOT NULL,
 decision ENUM('OPEN','CREATED','TERMINATED') NOT NULL DEFAULT 'OPEN', reason VARCHAR(64) NULL,
 KEY ix_decision_activity(activity_id,activity_version,decision,order_id)
) ENGINE=InnoDB;
CREATE TABLE token_stock_task (
 order_id BIGINT PRIMARY KEY, state ENUM('READY','RETRY','DONE','REVIEW') NOT NULL DEFAULT 'READY',
 attempts INT NOT NULL DEFAULT 0, next_attempt TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP, last_error VARCHAR(128) NULL,
 updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
 KEY ix_stock_task_due(state,next_attempt,order_id), FOREIGN KEY(order_id) REFERENCES token_order_decision(order_id)
) ENGINE=InnoDB;
