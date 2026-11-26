-- Catalogs for gridprice-lakehouse, one per environment.
--
-- These live outside the bundle: on Free Edition the Unity Catalog API (used by
-- `databricks catalogs create` and by bundle `catalogs` resources) refuses to
-- create a catalog on Default Storage ("Metastore storage root URL does not
-- exist"), while SQL on a SQL warehouse creates it there. Run with `make catalogs`
-- before the first `databricks bundle deploy`. Safe to re-run.

CREATE CATALOG IF NOT EXISTS gridprice_dev COMMENT 'gridprice-lakehouse dev environment';

CREATE CATALOG IF NOT EXISTS gridprice_prod COMMENT 'gridprice-lakehouse prod environment';
