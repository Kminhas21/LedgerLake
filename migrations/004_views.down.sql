-- Drop the view registry and its computed output.
--
-- BEGIN/COMMIT and IF EXISTS for the same reason as every other migration
-- in this project: psql autocommits per statement, so an unwrapped pair
-- could drop one table and fail on the other, and IF EXISTS keeps re-running
-- this harmless.
--
-- view_output is dropped first even though nothing here declares a foreign
-- key between the two tables (view_output.view_name/version are not a real
-- FK to materialized_views -- a version can be evaluated before or after its
-- registry row exists). Dropping output before the registry keeps the order
-- correct regardless, and costs nothing since both are dropped in the same
-- transaction either way.
BEGIN;

DROP TABLE IF EXISTS view_output;
DROP TABLE IF EXISTS materialized_views;

COMMIT;
