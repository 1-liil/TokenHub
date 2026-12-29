-- Additive migration, run only against an explicitly selected V0.5 schema.
CREATE TABLE IF NOT EXISTS model_provider (
 id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY, code VARCHAR(64) NOT NULL UNIQUE,
 name VARCHAR(120) NOT NULL, status ENUM('ACTIVE','INACTIVE') NOT NULL DEFAULT 'ACTIVE'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
CREATE TABLE IF NOT EXISTS model_service (
 id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY, provider_id BIGINT NOT NULL, model_key VARCHAR(100) NOT NULL,
 name VARCHAR(150) NOT NULL, purpose VARCHAR(500) NOT NULL, status ENUM('ON_SALE','OFF_SALE') NOT NULL DEFAULT 'OFF_SALE',
 UNIQUE KEY uq_model_provider_key(provider_id,model_key), KEY ix_model_listing(status,provider_id,id),
 FOREIGN KEY(provider_id) REFERENCES model_provider(id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
CREATE TABLE IF NOT EXISTS token_package (
 id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY, model_id BIGINT NOT NULL, sku VARCHAR(80) NOT NULL UNIQUE,
 name VARCHAR(150) NOT NULL, price_cents BIGINT NOT NULL CHECK(price_cents BETWEEN 0 AND 1000000000),
 token_count BIGINT NOT NULL CHECK(token_count BETWEEN 1 AND 1000000000000),
 status ENUM('ON_SALE','OFF_SALE') NOT NULL DEFAULT 'OFF_SALE', KEY ix_package_listing(model_id,status,id),
 FOREIGN KEY(model_id) REFERENCES model_service(id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
CREATE TABLE IF NOT EXISTS seckill_activity (
 id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY, package_id BIGINT NOT NULL, title VARCHAR(150) NOT NULL,
 price_cents BIGINT NOT NULL CHECK(price_cents BETWEEN 0 AND 1000000000),
 initial_stock INT NOT NULL CHECK(initial_stock > 0), stock INT NOT NULL,
 CHECK(stock >= 0 AND stock <= initial_stock),
 begin_epoch BIGINT NOT NULL, end_epoch BIGINT NOT NULL, version INT NOT NULL DEFAULT 1 CHECK(version > 0),
 status ENUM('DRAFT','PUBLISHED','CLOSED') NOT NULL DEFAULT 'DRAFT',
 CHECK(begin_epoch > 0 AND end_epoch > begin_epoch AND end_epoch < 1000000000000),
 snapshot_package_name VARCHAR(150), snapshot_token_count BIGINT, snapshot_model_key VARCHAR(100),
 snapshot_provider_code VARCHAR(64),
 KEY ix_activity_package(package_id,status,id), KEY ix_activity_window(status,begin_epoch,id),
 FOREIGN KEY(package_id) REFERENCES token_package(id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
CREATE TABLE IF NOT EXISTS token_order (
 id BIGINT NOT NULL PRIMARY KEY, user_id BIGINT UNSIGNED NOT NULL, activity_id BIGINT NOT NULL, package_id BIGINT NOT NULL,
 package_name VARCHAR(150) NOT NULL, amount_cents BIGINT NOT NULL CHECK(amount_cents BETWEEN 0 AND 1000000000),
 token_count BIGINT NOT NULL CHECK(token_count BETWEEN 1 AND 1000000000000),
 model_key VARCHAR(100) NOT NULL, provider_code VARCHAR(64) NOT NULL, activity_title VARCHAR(150) NOT NULL,
 activity_version INT NOT NULL, status ENUM('UNPAID') NOT NULL DEFAULT 'UNPAID',
 create_time TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
 UNIQUE KEY uq_user_activity(user_id,activity_id), KEY ix_token_order_owner(user_id,create_time,id),
 FOREIGN KEY(user_id) REFERENCES tb_user(id), FOREIGN KEY(activity_id) REFERENCES seckill_activity(id),
 FOREIGN KEY(package_id) REFERENCES token_package(id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
