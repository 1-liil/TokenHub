-- Repeatable fixture. Prices and package names are synthetic, not official pricing.
INSERT INTO model_provider(id,code,name) VALUES(1,'demo-labs','Demo Labs（演示）'),(2,'demo-vision','Demo Vision（演示）') ON DUPLICATE KEY UPDATE id=id;
INSERT INTO model_service(id,provider_id,model_key,name,purpose,status) VALUES
(1,1,'demo-text-v1','Demo Text','文本生成、摘要与对话','ON_SALE'),
(2,2,'demo-vision-v1','Demo Vision','图像理解与结构化描述','ON_SALE') ON DUPLICATE KEY UPDATE id=id;
INSERT INTO token_package(id,model_id,sku,name,price_cents,token_count,status) VALUES
(1,1,'DEMO-TEXT-100K','文本推理 10 万 Token（演示）',1250,100000,'ON_SALE'),
(2,2,'DEMO-VISION-20K','图像理解 2 万 Token（演示）',990,20000,'ON_SALE') ON DUPLICATE KEY UPDATE id=id;
INSERT INTO tb_user(id,phone,nick_name) VALUES(900001,'19900000999','TokenHub Demo Operator') ON DUPLICATE KEY UPDATE id=id;
