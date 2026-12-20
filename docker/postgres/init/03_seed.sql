\connect ecommerce
-- Comptes de démonstration (mots de passe hachés bcrypt : client123 / commercial123 / admin123)
INSERT INTO app.users(full_name, email, password_hash, role, city, birth_year, consent_marketing, consent_at) VALUES
 ('Sara Bennani',   'client@demo.ma',     '$2b$12$GMReVlpZz64hO2mudBTfKeA0fq1EHZhDEhi1d5zcEroy7rNNVU34W', 'Client',         'Casablanca', 1998, TRUE, now()),
 ('Youssef Amrani', 'commercial@demo.ma', '$2b$12$jrRvV4d3RgDZqzEqFZSbSevYuHnhThJ6jADxvqsiCbCFJgfqdeSfG', 'Commercial',     'Rabat',      1990, FALSE, NULL),
 ('Nadia El Fassi', 'admin@demo.ma',      '$2b$12$CNoO7FkqEkt0c/1dV78V6OS2gGTvwPknN4vGhKbxoP45ez8/2IzN2', 'Administrateur', 'Fès',        1987, FALSE, NULL);

INSERT INTO app.products(id, name, category, price, color_a, color_b) VALUES
 ('p1','Manteau laine camel','Textile',1890,'#8d5a3c','#e7c7a4'),
 ('p2','Babouches cuir cognac','Textile',420,'#6b3a2a','#efd3bf'),
 ('p3','Plaid berbère écru','Maison',760,'#7a6a58','#f3e6d4'),
 ('p4','Lampe laiton arche','Maison',980,'#8a6a32','#f0ddb0'),
 ('p5','Huile d''argan 50 ml','Beauté',160,'#c45c26','#f6d7c4'),
 ('p6','Savon noir hammam','Beauté',85,'#3f4a3a','#d7e0cf'),
 ('p7','Miel de thym 250 g','Épicerie',95,'#c48a1a','#f8e7bf'),
 ('p8','Thé vert menthe','Épicerie',45,'#2f6b4f','#d5eadc'),
 ('p9','Djellaba lin blanc','Textile',690,'#9b8c7a','#efe6da'),
 ('p10','Foulard soie safran','Textile',240,'#b8742a','#f6dfbd'),
 ('p11','Kilim laine 120x180','Maison',1450,'#7c3b2e','#ecd0c4'),
 ('p12','Tajine terre cuite','Maison',180,'#a0522d','#f2d4c2'),
 ('p13','Pouf cuir brodé','Maison',540,'#6e4b2a','#ead8c3'),
 ('p14','Ghassoul 250 g','Beauté',70,'#6b5a4a','#e6ddd2'),
 ('p15','Eau de rose 200 ml','Beauté',65,'#b5476a','#f5d6e0'),
 ('p16','Crème nigelle','Beauté',140,'#3b3b3b','#dddddd'),
 ('p17','Amlou 300 g','Épicerie',120,'#8a5a2b','#efdcc3'),
 ('p18','Ras el hanout 100 g','Épicerie',55,'#b3541e','#f6d9c4'),
 ('p19','Dattes Majhoul 1 kg','Épicerie',160,'#5a3420','#e5d1c3'),
 ('p20','Huile d''olive 1 L','Épicerie',110,'#6b7a2a','#e4ebc8');
