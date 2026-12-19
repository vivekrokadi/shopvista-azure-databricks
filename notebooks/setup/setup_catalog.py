%sql 

CREATE CATALOG IF NOT EXISTS ecommerce
MANAGED LOCATION ''




%sql

use catalog ecommerce



%sql
create schema if not exists ecommerce.bronze;
create schema if not exists ecommerce.silver;
create schema if not exists ecommerce.gold;