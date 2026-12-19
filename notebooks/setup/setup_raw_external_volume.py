use catalog ecommerce;

create schema if not exists raw;

create external volume if not exists raw.raw_landing
location ''
COMMENT 'landing zone for raw data';