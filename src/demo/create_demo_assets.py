# Databricks notebook source
import re
for key in ('catalog','demo_schema','schema','demo_rows','demo_marker'):
    dbutils.widgets.text(key, '')
cat, demo, monitor = [dbutils.widgets.get(k) for k in ('catalog','demo_schema','schema')]
if not all(re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', x) for x in (cat,demo,monitor)) or demo==monitor:
    raise ValueError('Use a separate simple demo_schema')
n=int(dbutils.widgets.get('demo_rows'))
if not 1<=n<=5000: raise ValueError('demo_rows must be between 1 and 5000')
ns=f'{cat}.{demo}'
spark.sql(f'CREATE SCHEMA IF NOT EXISTS {ns}')
marker=dbutils.widgets.get('demo_marker')
if not marker: raise ValueError('Missing demo deployment marker')
marker_table=f'{ns}.zh_demo_marker'
if spark.catalog.tableExists(marker_table):
    if [r.marker for r in spark.read.table(marker_table).limit(2).collect()] != [marker]:
        raise RuntimeError('Demo schema belongs to another deployment')
else:
    if spark.sql(f'SHOW TABLES IN {ns}').limit(1).count():
        raise RuntimeError('Use an empty dedicated demo schema')
    spark.createDataFrame([(marker,)],'marker string').write.format('delta').saveAsTable(marker_table)
spark.sql(f"ALTER TABLE {marker_table} SET TAGS ('zombiehunter_protect'='true')")
# IF NOT EXISTS avoids overwriting a user-owned table on repeated deployment.
spark.sql(f'''CREATE TABLE IF NOT EXISTS {ns}.shared_orders USING DELTA AS
SELECT id AS order_id, CASE WHEN id%2=0 THEN 'North' ELSE 'South' END AS region,
CAST(10+id%90 AS DECIMAL(12,2)) AS amount FROM range({n})''')
for name in ('active_output','unused_output','dormant_output','shared_job_active','shared_job_unused','pause_demo_output'):
    spark.sql(f'CREATE TABLE IF NOT EXISTS {ns}.{name} USING DELTA AS SELECT * FROM {ns}.shared_orders WHERE false')
spark.sql(f'CREATE TABLE IF NOT EXISTS {ns}.protected_table USING DELTA AS SELECT * FROM {ns}.shared_orders')
spark.sql(f"ALTER TABLE {ns}.protected_table SET TAGS ('zombiehunter_protect'='true')")
for name, source in [('active_view','active_output'),('unused_view','unused_output'),('isolated_view','shared_orders')]:
    spark.sql(f'CREATE VIEW IF NOT EXISTS {ns}.{name} AS SELECT * FROM {ns}.{source}')
