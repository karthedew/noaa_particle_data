-- Polaris relational-jdbc requires this schema before realm bootstrap.
-- This runs only when PostgreSQL initializes an empty PGDATA.
CREATE SCHEMA IF NOT EXISTS polaris_schema;
