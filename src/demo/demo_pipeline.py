"""Small triggered pipeline with a shared input and two distinct output branches."""
from pyspark import pipelines as dp
from pyspark.sql import functions as F
import re


def source(name):
    cat=spark.conf.get('zombiehunter.catalog')
    sch=spark.conf.get('zombiehunter.demo_schema')
    if not all(re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*',v) for v in (cat,sch)):
        raise ValueError('Invalid demo namespace')
    return f'{cat}.{sch}.{name}'


@dp.materialized_view(name='demo_active_mv')
def active_mv():
    return spark.read.table(source('active_output')).groupBy('region').agg(F.sum('amount').alias('revenue'))


@dp.materialized_view(name='demo_unused_mv')
def unused_mv():
    return spark.read.table(source('unused_output')).groupBy('region').agg(F.sum('amount').alias('revenue'))


@dp.table(name='demo_unused_stream')
def unused_stream():
    return spark.readStream.table(source('shared_orders'))
