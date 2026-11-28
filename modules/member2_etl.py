# AI attribution: OpenAI, Codex, November 28, 2026, this project chat.
# Codex generated and debugged this ETL implementation and its validation tests.
# References: https://spark.apache.org/docs/4.0.1/sql-data-sources-csv.html
# https://spark.apache.org/docs/4.0.1/api/python/reference/pyspark.sql/api/pyspark.sql.functions.collect_set.html
import json
import time
from functools import reduce
from pyspark.sql import functions as F, Window
from pyspark import StorageLevel


M2_SCHEMAS = {
    'orders': 'order_id long, user_id long, eval_set string, order_number int, order_dow int, order_hour_of_day int, days_since_prior_order double',
    'order_products__prior': 'order_id long, product_id int, add_to_cart_order int, reordered int',
    'products': 'product_id int, product_name string, aisle_id int, department_id int',
    'aisles': 'aisle_id int, aisle string',
    'departments': 'department_id int, department string',
}


def m2_read(spark, raw_root):
    return {name: spark.read.options(header=True, enforceSchema=False,
                mode='FAILFAST', multiLine=(name == 'products'), escape='"')
            .schema(schema).csv(raw_root.rstrip('/') + '/' + name + '.csv')
            for name, schema in M2_SCHEMAS.items()}


def m2_build(spark, tables, holdout=True):
    metrics, cached = {}, []

    def cache(df):
        cached.append(df.persist(StorageLevel.MEMORY_AND_DISK))
        return cached[-1]

    def clean(name, condition, keys):
        raw = tables[name]
        total = raw.count()
        good = cache(raw.filter(F.coalesce(condition, F.lit(False))))
        valid = good.count()
        unique = cache(good.dropDuplicates())
        count = unique.count()
        metrics[name] = dict(raw_rows=total, invalid_rows=total-valid,
                             exact_duplicates_removed=valid-count, clean_rows=count)
        if not count:
            raise ValueError(name + ': no valid rows')
        if keys and unique.groupBy(*keys).count().filter('count > 1').limit(1).count():
            raise ValueError(name + ': conflicting duplicate keys ' + str(keys))
        return unique

    def positive(*names):
        return reduce(lambda a, b: a & b, [F.col(n) > 0 for n in names])

    def named(name):
        return F.length(F.trim(F.col(name))) > 0

    def check_fk(child, parent, key, label):
        missing = child.join(parent.select(key), key, 'left_anti').count()
        metrics[label] = missing
        if missing:
            raise ValueError(f'{label}: {missing} rows have unmatched {key}')

    try:
        orders = clean('orders', positive('order_id', 'user_id', 'order_number') &
            F.col('eval_set').isin('prior', 'train', 'test') &
            F.col('order_dow').between(0, 6) & F.col('order_hour_of_day').between(0, 23) &
            ((F.col('days_since_prior_order').isNull() & (F.col('order_number') == 1)) |
             (F.col('days_since_prior_order').between(0, 30) & ~F.isnan('days_since_prior_order'))), ['order_id'])
        if orders.groupBy('user_id', 'order_number').count().filter('count > 1').limit(1).count():
            raise ValueError('orders: repeated order_number for one user')
        products = clean('products', positive('product_id', 'aisle_id', 'department_id') & named('product_name'), ['product_id'])
        aisles = clean('aisles', positive('aisle_id') & named('aisle'), ['aisle_id'])
        departments = clean('departments', positive('department_id') & named('department'), ['department_id'])
        purchases = clean('order_products__prior', positive('order_id', 'product_id', 'add_to_cart_order') &
                          F.col('reordered').isin(0, 1), None)
        pairs = cache(purchases.select('order_id', 'product_id').dropDuplicates())
        pair_count = pairs.count()
        metrics['duplicate_pairs_removed'] = metrics['order_products__prior']['clean_rows'] - pair_count
        prior = orders.filter("eval_set = 'prior'")
        check_fk(products, aisles, 'aisle_id', 'unmatched_aisles')
        check_fk(products, departments, 'department_id', 'unmatched_departments')
        check_fk(pairs, products, 'product_id', 'unmatched_products')
        check_fk(pairs, prior, 'order_id', 'unmatched_prior_orders')
        check_fk(prior, pairs.select('order_id').distinct(), 'order_id', 'prior_orders_without_items')
        catalog = cache(products.join(aisles, 'aisle_id').join(departments, 'department_id')
                        .select('product_id', 'product_name', 'aisle_id', 'aisle', 'department_id', 'department'))
        if holdout:
            w = Window.partitionBy('user_id')
            prior = prior.withColumn('_last', F.max('order_number').over(w)).withColumn('_n', F.count('*').over(w))
            prior = prior.withColumn('split', F.when((F.col('order_number') == F.col('_last')) &
                                      (F.col('_n') >= 2), 'test').otherwise('train')).drop('_last', '_n')
        else:
            prior = prior.withColumn('split', F.lit('train'))
        transactions = cache(pairs.join(prior, 'order_id').join(catalog, 'product_id')
            .select('order_id', 'user_id', 'product_id', 'product_name', 'aisle_id', 'aisle',
                    'department_id', 'department', 'order_number', 'order_dow',
                    'order_hour_of_day', 'days_since_prior_order', 'split'))
        if transactions.count() != pair_count:
            raise AssertionError('Join changed the number of unique order/product pairs')
        baskets = cache(transactions.groupBy('order_id', 'user_id', 'order_number', 'split')
                        .agg(F.sort_array(F.collect_set('product_id')).alias('items')))
        metrics['baskets_by_split'] = {r['split']: r['count'] for r in baskets.groupBy('split').count().collect()}
        if not metrics['baskets_by_split'].get('train'):
            raise ValueError('No training baskets')
        metrics['transaction_rows'] = pair_count
        metrics['catalog_products'] = catalog.count()
        metrics['basket_count'] = sum(metrics['baskets_by_split'].values())
        metrics['holdout'] = holdout
        metrics['split_policy'] = 'Last prior order held out for users with >=2 prior orders; single-order users train' if holdout else 'All prior orders train'
        metrics['schemas'] = {name: df.schema.jsonValue() for name, df in
                              [('transactions', transactions), ('baskets', baskets), ('products', catalog)]}
        return dict(transactions=transactions, baskets=baskets, products=catalog, metrics=metrics, cached=cached)
    except Exception:
        for df in cached:
            df.unpersist()
        raise


def m2_release(result):
    for df in result['cached']:
        df.unpersist()


def m2_run(spark, raw_root, output_root, holdout=True):
    started = time.perf_counter()
    result = m2_build(spark, m2_read(spark, raw_root), holdout)
    paths = {name: output_root.rstrip('/') + '/' + name for name in
             ['transactions', 'baskets', 'products', 'metrics']}
    try:
        for name in ['transactions', 'baskets', 'products']:
            writer = result[name].write.mode('errorifexists')
            if name != 'products':
                writer = writer.partitionBy('split')
            writer.parquet(paths[name])
        result['metrics'].update(raw_root=raw_root, paths=paths, spark_version=spark.version,
                                 elapsed_seconds=time.perf_counter()-started)
        spark.createDataFrame([(json.dumps(result['metrics']),)], ['value']).coalesce(1).write.mode('errorifexists').text(paths['metrics'])
        for name in ['transactions', 'baskets', 'products']:
            spark.read.parquet(paths[name]).createOrReplaceTempView('m2_' + name)
        print(json.dumps(result['metrics'], indent=2))
        return result['metrics']
    finally:
        m2_release(result)


if __name__ == '__main__':
    import argparse
    from pyspark.sql import SparkSession
    parser = argparse.ArgumentParser()
    parser.add_argument('--raw', required=True)
    parser.add_argument('--output', required=True)
    parser.add_argument('--no-holdout', action='store_true')
    args = parser.parse_args()
    spark = SparkSession.builder.appName('CP422-Member2-ETL').getOrCreate()
    spark.sparkContext.setLogLevel('WARN')
    try:
        m2_run(spark, args.raw, args.output, not args.no_holdout)
    finally:
        spark.stop()
