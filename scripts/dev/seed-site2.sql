-- Second site: small databases, "application" also exists on the first site
CREATE DATABASE application;
\c application;
CREATE TABLE data(id serial, data text);
INSERT INTO data (data) SELECT g.id::text || ' site2 data' FROM generate_series(1, 10000) AS g (id);

CREATE DATABASE inventory;
\c inventory;
CREATE TABLE items(id serial, name text);
INSERT INTO items (name) SELECT 'item ' || g.id::text FROM generate_series(1, 10000) AS g (id);
