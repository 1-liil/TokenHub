-- Development only. Run with tokenhub_dev selected; does not create orders, stock or tokens.
-- Demo operator is a reserved local fixture; do not import into shared or production databases.
INSERT INTO tb_user(id, phone, nick_name) VALUES (900001, '19900000999', 'TokenHub Demo Operator')
ON DUPLICATE KEY UPDATE id=id;
INSERT INTO tb_shop_type(id,name,icon,sort) VALUES (900001,'TokenHub Demo','/types/ms.png',1)
ON DUPLICATE KEY UPDATE id=id;
INSERT INTO tb_shop(id,name,type_id,images,area,address,x,y,avg_price,sold,comments,score,open_hours)
VALUES (900001,'Demo Inference Model',900001,'/imgs/icons/default-icon.png','Demo','Demo',0,0,80,0,0,0,'00:00-24:00')
ON DUPLICATE KEY UPDATE id=id;
