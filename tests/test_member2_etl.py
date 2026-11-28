# AI attribution: OpenAI Codex generated and debugged these tests, November 28, 2026.
import csv
import json
import sys
from pathlib import Path
import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'modules'))
from member2_etl import M2_SCHEMAS, m2_read, m2_build, m2_release


@pytest.fixture(scope='session')
def spark():
    s = (SparkSession.builder.master('local[2]').appName('Member2-tests')
         .config('spark.sql.shuffle.partitions', '2').config('spark.ui.enabled', 'false')
         .config('spark.hadoop.fs.defaultFS', 'file:///').getOrCreate())
    s.sparkContext.setLogLevel('ERROR')
    yield s
    s.stop()


@pytest.fixture
def raw(tmp_path):
    rows = {
        'orders': [(10, 1, 'prior', 1, 0, 8, None), (11, 1, 'prior', 2, 1, 9, 7),
                   (12, 1, 'train', 3, 2, 10, 7), (20, 2, 'prior', 1, 3, 12, None)],
        'order_products__prior': [(10, 1, 1, 0), (10, 2, 2, 0), (10, 1, 1, 0),
                                   (10, 1, 3, 0), (11, 2, 1, 1), (11, 3, 2, 0),
                                   (20, 3, 1, 0), (None, 1, 1, 0), (10, 0, 4, 0)],
        'products': [(1, 'Bread, whole wheat', 1, 1), (2, 'Milk "fresh"', 2, 2), (3, 'Eggs', 2, 2)],
        'aisles': [(1, 'Bakery'), (2, 'Dairy')],
        'departments': [(1, 'Bread'), (2, 'Refrigerated')],
    }
    for name, values in rows.items():
        with (tmp_path / (name + '.csv')).open('w', newline='') as f:
            writer = csv.writer(f)
            writer.writerow([part.strip().split()[0] for part in M2_SCHEMAS[name].split(',')])
            writer.writerows(values)
    return tmp_path


def test_notebook_end_to_end(spark, raw, tmp_path):
    notebook = json.loads((Path(__file__).resolve().parents[1] / 'notebook/member2_etl.ipynb').read_text())
    assert len(notebook['cells']) == 1 and notebook['cells'][0]['cell_type'] == 'code'
    scope = dict(spark=spark, M2_RAW_ROOT=raw.as_uri(), M2_OUTPUT_ROOT=(tmp_path/'output').as_uri(), M2_RUN=True)
    exec(compile(''.join(notebook['cells'][0]['source']), 'member2_notebook', 'exec'), scope)
    baskets = {r.order_id: (r.items, r.split) for r in spark.table('m2_baskets').collect()}
    assert baskets == {10: ([1, 2], 'train'), 11: ([2, 3], 'test'), 20: ([3], 'train')}
    assert spark.table('m2_transactions').count() == 5
    assert spark.table('m2_products').filter(F.col('product_name') == 'Milk "fresh"').count() == 1
    metrics = scope['m2_metrics']
    assert metrics['order_products__prior']['invalid_rows'] == 2
    assert metrics['order_products__prior']['exact_duplicates_removed'] == 1
    assert metrics['duplicate_pairs_removed'] == 1
    assert spark.table('m2_transactions').filter('order_id = 10 AND days_since_prior_order IS NULL').count() == 2
    assert spark.read.text((tmp_path/'output/metrics').as_uri()).count() == 1


def test_no_holdout(spark, raw):
    result = m2_build(spark, m2_read(spark, raw.as_uri()), holdout=False)
    try:
        assert result['metrics']['baskets_by_split'] == {'train': 3}
    finally:
        m2_release(result)


def test_conflicting_keys(spark, raw):
    tables = m2_read(spark, raw.as_uri())
    tables['products'] = tables['products'].unionByName(tables['products'].filter('product_id = 1').withColumn('product_name', F.lit('Conflict')))
    with pytest.raises(ValueError, match='conflicting duplicate keys'):
        m2_build(spark, tables)


def test_orphan_product(spark, raw):
    tables = m2_read(spark, raw.as_uri())
    tables['order_products__prior'] = tables['order_products__prior'].unionByName(
        tables['order_products__prior'].filter('order_id = 20').withColumn('product_id', F.lit(999)))
    with pytest.raises(ValueError, match='unmatched_products'):
        m2_build(spark, tables)


def test_bad_numeric_csv(spark, raw):
    with (raw/'orders.csv').open('a') as f:
        f.write('not_an_id,1,prior,4,1,12,7\n')
    with pytest.raises(Exception):
        m2_build(spark, m2_read(spark, raw.as_uri()))
