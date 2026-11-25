-- One-time Snowflake setup for the India Air Quality pipeline.
--
-- How to run: `python -m ingestion.snowflake_keygen` writes a copy of this file with your
-- public key filled in (secrets/snowflake_setup.sql). Open a SQL worksheet in Snowsight,
-- paste that file, and click "Run All". Re-running it is safe.
--
-- What it creates:
--   AQ_WH             X-Small warehouse, suspends after 60 s idle (cost control)
--   AQ_MONTHLY_LIMIT  resource monitor: suspends AQ_WH after 10 credits in a month
--   AQ_DB             database (schemas are created by the pipeline itself)
--   AQ_PIPELINE_ROLE  role used by the loader, dbt and Airflow
--   SVC_AQ_PIPELINE   service user, key-pair login only (no password exists)

use role accountadmin;

create resource monitor if not exists aq_monthly_limit
  with credit_quota = 10
       frequency = monthly
       start_timestamp = immediately
  triggers on 80 percent do notify
           on 100 percent do suspend
           on 110 percent do suspend_immediate;

use role sysadmin;

create warehouse if not exists aq_wh
  warehouse_size = xsmall
  auto_suspend = 60
  auto_resume = true
  initially_suspended = true
  statement_timeout_in_seconds = 900
  comment = 'India Air Quality pipeline: loads, dbt, checks';

create database if not exists aq_db
  comment = 'India Air Quality & Weather pipeline (RAW, staging, marts)';

use role accountadmin;
alter warehouse aq_wh set resource_monitor = aq_monthly_limit;

use role useradmin;

create role if not exists aq_pipeline_role
  comment = 'Loader, dbt and Airflow for the India Air Quality pipeline';
grant role aq_pipeline_role to role sysadmin;  -- admins can see everything the pipeline builds

create user if not exists svc_aq_pipeline
  type = service
  default_role = aq_pipeline_role
  default_warehouse = aq_wh
  comment = 'India Air Quality pipeline service user (key-pair auth only)';
alter user svc_aq_pipeline set rsa_public_key = '<RSA_PUBLIC_KEY>';
grant role aq_pipeline_role to user svc_aq_pipeline;

use role securityadmin;
grant usage on warehouse aq_wh to role aq_pipeline_role;
grant usage, create schema on database aq_db to role aq_pipeline_role;

-- Check: the fingerprint here should match the one snowflake_keygen printed.
desc user svc_aq_pipeline;
