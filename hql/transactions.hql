SET hive.support.concurrency=true;
SET hive.enforce.bucketing=true;
SET hive.exec.dynamic.partition.mode=nonstrict;
SET hive.txn.manager=org.apache.hadoop.hive.ql.lockmgr.DbTxnManager;
 
CREATE DATABASE IF NOT EXISTS mosaic_curation LOCATION 'gs://ap-ecpcon-bld-01-stb-euwe2-mosaic-curation-01/';
 
use mosaic_curation;
 
CREATE TABLE mosaic_curation.transactions(
SOURCE_TXN_UNIQUE_ID STRING,
TXN_EXTERNAL_SOURCE_SYSTEM_ID STRING,
RUN_TIMESTAMP STRING,
SOURCE_TXN_NUM STRING,
ACCOUNT_SOURCE_UNIQUE_ID STRING,
ACCOUNT_EXTERNAL_SOURCE_SYSTEM_ID STRING,
ACCOUNT_SOURCE_REF_ID STRING,
CUSTOMER_SOURCE_UNIQUE_ID STRING,
CUSTOMER_EXTERNAL_SOURCE_SYSTEM_ID STRING,
PRIMARY_CUST_SRCE_REF_ID STRING,
BRANCH_ID STRING,
BRANCH_EXTERNAL_SOURCE_SYSTEM_ID STRING,
TXN_SOURCE_TYPE_CODE STRING,
TXN_STATUS_CODE STRING,
TXN_CHANNEL_CODE STRING,
EMPLOYEE_ID STRING,
EMPLOYEE_EXTERNAL_SOURCE_SYSTEM_ID STRING,
BUSINESS_DATE STRING,
LOAD_DATE STRING)                             
PARTITIONED BY (                                                      
  year string,
  month string,
  day string) stored as orc;
