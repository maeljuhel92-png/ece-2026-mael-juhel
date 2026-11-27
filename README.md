# Lab 2: Object storage with S3

## Summary

- Configured S3 access and used my personal bucket.
- Uploaded, listed, downloaded, renamed and deleted objects with `aws s3` and `s5cmd`.
- Tested metadata, presigned URLs, multipart upload, versioning, lifecycle rules and access control.
- Uploaded `users.csv` and `orders.csv` to `bronze/` from a Kubernetes Job.

## Questions

### Why are the credentials stored in a Secret and not in a ConfigMap?

A ConfigMap is plain text and meant for non-sensitive settings. A Secret is designed for sensitive data: access can be
restricted with RBAC, it can be encrypted at rest, and its values are not displayed by default.

### What happens if the Job runs again tomorrow? How would production provide credentials?

The Onyxia credentials are temporary, so they will have expired and the Job will fail with an authentication error.
In production, credentials are issued and renewed automatically, for example with a workload identity linked to the
service account (IAM role for service accounts) or a secret manager like Vault.

### How would you turn this Job into a daily ingestion?

Use a Kubernetes `CronJob` with a schedule such as `0 2 * * *`, and move the Job spec under `jobTemplate`. Also use
credentials that do not expire and write to a date-based prefix (e.g. `bronze/users/date=2026-09-14/`) so each run
keeps its own data.


# Lab 6 : Introduction to Spark's RDD API

## 1. RDD creation and partitions

`textFile()` returns a small number of partitions for these files, and `repartition(8)` then gives exactly 8.

### What decides the number of partitions `textFile()` picks by default, for a file this size?

`textFile(path, minPartitions)` uses `minPartitions = min(defaultParallelism, 2)` when none is given. The real count then comes from Hadoop's input splits, computed from the file size and the split size. A small file fits in one or two splits, so Spark ends up with about 2 partitions. A very large file would get roughly one per block.

### `repartition()` vs `coalesce()`: which one shuffles?

`repartition(n)` always performs a full shuffle and can increase or decrease the partition count. `coalesce(n)` merges existing partitions without a shuffle by default, so it is cheaper, but it can only reduce the count (unless `shuffle=True`) and can leave partitions unbalanced.

## 2. Lazy evaluation and lineage

`toDebugString()` only prints the lineage (file read, then `filter`), and no job runs until `count()` is called. Each `count()` appears as a job in the Spark UI.

### Does a second `orders_data.count()` show a new stage in the Spark UI? Why?

Yes, each action submits a new job with its own stage. `orders_data` is not cached, so Spark recomputes the whole lineage (read the file, then `filter`) every time. Transformations only record the lineage, and nothing is kept between actions unless it is persisted.

### At which point would `.cache()` change that answer?

Calling `orders_data.cache()` before the first `count()`. The first `count()` computes the RDD and keeps the partitions in memory, and the second `count()` reads from memory (stages skipped or much faster in the UI). Calling `.cache()` after the first `count()` would not help for that run: caching is itself lazy, so the data is only stored the next time an action computes it.

## 3. The cost of no schema: the multiline address

`users_lines.count()` is higher than the real number of users, because each address takes a second physical line. After the UUID filter, `users_records.count()` equals the number of users from the DataFrame lab.

### Why does `spark.read.csv(multiLine=True)` not have this problem, while `sc.textFile()` does?

`textFile()` splits the file on every newline character. It has no notion of quoting or of a record spanning several lines, so the second line of an address becomes a separate element. The CSV reader with `multiLine=True` parses quoted fields and keeps a newline inside the quotes as part of the field, so one user stays one row.

### What has to be true of a file format for a line-oriented reader like `textFile()` to be safe?

Every record must fit on exactly one physical line, and a newline must never appear inside a record. Examples are CSV without embedded newlines, JSON Lines and plain log files. The file must also be splittable at any line boundary without losing context, which is what lets Spark cut it into partitions.

Note: the UUID filter only drops the continuation lines. It does not reattach them, so address fields are still unusable from this RDD.

## 4. Manual parsing of orders

### What would happen if one line in `orders.csv` had an extra comma inside `product`?

`line.split(",")` would return 6 values instead of 5, and the unpacking in `parse_order` would raise `ValueError: too many values to unpack`. Because of lazy evaluation, nothing fails when the `map` is defined. The job fails at the first action that processes that row (`take(3)` or `count()`), after the task retries.

### Where does the DataFrame API perform the equivalent check, and when?

When the data is read. The CSV reader applies a schema (declared or inferred) and handles malformed rows according to its mode: `PERMISSIVE` (default, bad fields become null), `DROPMALFORMED` or `FAILFAST`. Type errors, such as a `quantity` that is not an integer, are handled at the same stage instead of inside user code.

## 5. Key-value RDDs: total quantity per user

Both versions return the same totals. In the Spark UI (Stages tab), the `groupByKey` stage shows a larger shuffle write and shuffle read than the `reduceByKey` one.

### What does `groupByKey` shuffle instead, and why is that more expensive?

`reduceByKey` first combines the values per key inside every partition (map-side combine), so each partition sends at most one partial sum per key. `groupByKey` has no combine step: it shuffles every single `(key, value)` pair across the network and builds the full list per key on the reducer side. That means more data written and read, more serialization, and a risk of memory pressure when a key has very many values.

### For which aggregations would `groupByKey` be unavoidable?

Those that need all the values of a key at once and cannot be computed incrementally from partial results: a median or exact percentile, sorting the values of a key, collecting all values into a list. Sums, counts, min/max and averages can be expressed with `reduceByKey`, `aggregateByKey` or `combineByKey`.

## 6. Manual deduplication

`orders_dedup.count()` is lower than or equal to `orders_rdd.count()`: it is the number of distinct `order_id` values.

### What plays the role of `partitionBy()` here?

The `reduceByKey` call. Keyed by `order_id`, it shuffles all records with the same key to the same partition (hash partitioning), and the `most_recent` combiner reduces them to one. The shuffle and the grouping both come from `reduceByKey`.

### Which version states the intent more directly?

The window function: `row_number() OVER (PARTITION BY order_id ORDER BY ordered_at DESC)` reads as "keep the latest row per order". The `reduceByKey` version needs a hand-written comparison, relies on the `date` strings comparing correctly (ISO format), and requires an associative and commutative combiner. It is still efficient because it combines on the map side before the shuffle.

## 7. Joining orders with users

### What would need to be true of how `orders_kv` and `users_kv` are partitioned for Spark to skip the shuffle?

Both RDDs must use the same partitioner (for example `partitionBy(n)` with the same `n`) and be persisted so the partitioning is not lost. Matching keys are then already on the same partitions and the join is narrow. Without a known partitioner, `join()` shuffles both RDDs.

### What changes with `leftOuterJoin()` if a `user_id` in `orders` has no matching user?

With `join()` (inner), the order is dropped. With `leftOuterJoin()`, the order is kept and the user side is `None`: `(user_id, (order, None))`.

### What is the risk of calling `.collect()` on `enriched` for a much larger dataset?

`collect()` brings every element of every partition to the driver's single JVM. On a large dataset this can exhaust driver memory (`OutOfMemoryError`), exceed `spark.driver.maxResultSize`, and be slow. Safer options are `take(n)`, `sample`, aggregating first, or writing the result to storage.

## 8. Exercises

### 1. `aggregateByKey`

```python
agg = (orders_rdd.map(lambda o: (o["user_id"], o["quantity"]))
       .aggregateByKey((0, 0),
                       lambda acc, q: (acc[0] + 1, acc[1] + q),
                       lambda a, b: (a[0] + b[0], a[1] + b[1])))
avg = agg.mapValues(lambda t: t[1] / t[0])
avg.take(5)
```

One pass produces `(order_count, total_quantity)` per user, and `mapValues` turns it into the average order quantity.

### 2. Fake `user_id` and `leftOuterJoin`

```python
fake = sc.parallelize([{"order_id": "fake-1", "user_id": "fake-user",
                        "date": "2026-01-01", "quantity": 1, "product": "test"}])
orders_fake = orders_rdd.union(fake)
left = orders_fake.map(lambda o: (o["user_id"], o)).leftOuterJoin(users_kv)
orphans = left.filter(lambda kv: kv[1][1] is None)
print(orphans.count())
```

The injected order has no matching user, so it comes back with `None` on the user side and is counted by the filter.

### 3. DataFrame version

```python
from pyspark.sql import Row
df = spark.createDataFrame(orders_rdd.map(lambda o: Row(**o)))
df.groupBy("user_id").sum("quantity").explain()
print(user_quantity.toDebugString().decode())
```

The DataFrame version is one expression instead of a `map`/`reduceByKey` chain. `explain()` shows an optimized physical plan (partial `HashAggregate`, `Exchange hashpartitioning`, final `HashAggregate`) chosen by Catalyst, while `toDebugString()` only shows the lineage exactly as written, with no optimization.

### 4. Cache timing

```python
import time
uncached = orders_data.map(parse_order)

def timed(rdd, label):
    t = time.perf_counter(); rdd.count()
    print(label, round(time.perf_counter() - t, 3), "s")

timed(orders_rdd, "cached, 1st")
timed(orders_rdd, "cached, 2nd")
timed(uncached, "uncached, 1st")
timed(uncached, "uncached, 2nd")
```

With the cache, repeated actions are faster because parsing is not redone, and the Storage tab of the Spark UI lists the cached RDD and its size in memory. Without it, the Storage tab is empty and each action re-reads and re-parses the file.

# Lab 7 Bronze to Silver with PySpark and Iceberg

A hands-on lab that builds the **silver layer** of a medallion architecture using **Apache Spark (PySpark)**, reading raw CSV files from S3-compatible object storage and writing cleaned data back as **Parquet** and **Apache Iceberg** tables.

It reproduces the same silver layer as the companion dbt lab (`stg_users`, `stg_orders`), so the two approaches (SQL with dbt/DuckDB vs. Spark) can be compared side by side.

## Stack

| Component | Version / role |
|-----------|----------------|
| Apache Spark / PySpark | 4.1.4, transformation engine (`local[*]` mode) |
| Apache Iceberg | 1.11.0, runtime `iceberg-spark-runtime-4.1_2.13`, table format for the silver layer |
| Hadoop-AWS (S3A) | 3.4.2, Spark connector to S3 with temporary STS credentials |
| S3 (Onyxia object storage) | Storage for bronze, silver and warehouse data |
| DuckDB | Validate and compare the outputs |
| uv | Python environment and project management |

## What it covers

1. **SparkSession with S3 access**: configure the S3A connector with temporary credentials (`TemporaryAWSCredentialsProvider`) and declare an Iceberg catalog named `lab`.
2. **Bronze layer**: read `users.csv` and `orders.csv` directly from S3.
3. **Silver layer**:
   - Users: rename, trim, cast, and parse the multi-line `address` into `street`, `city`, `state`, `zip_code` (with NULL handling for military addresses).
   - Orders: type casting and deduplication with a window function (`row_number()`).
   - The same logic written twice: **DataFrame API** and **Spark SQL**.
4. **Parquet output**: write the silver layer to `s3a://<bucket>/silver/spark/`.
5. **Iceberg output**: write tables to the `lab.silver` namespace and inspect `data/` and `metadata/`, snapshots, and files.
6. **Comparison with dbt**: row counts, schemas, output layout, testing, lineage, and when to pick which tool.

## Project layout

```
.
├── README.md
├── pyproject.toml / uv.lock        # uv project with the dataset generators
├── src/ece_2026_mael_juhel/        # dataset-users and dataset-orders generators
├── job-upload-bronze.yaml          # Kubernetes Job that uploads the bronze CSV files
└── warehouse/
    └── silver/
        ├── orders/metadata/        # Iceberg metadata (committed)
        └── users/metadata/         # Iceberg metadata (committed)
```

Only Iceberg **metadata** is versioned in Git. Data files stay in the bucket.

## Prerequisites

- An Onyxia `vscode-pyspark` service with at least `cpu: 4` and `memory: 4Gi`
- A uv project set up in a previous lab
- Bronze datasets uploaded to `s3://<bucket>/bronze/users.csv` and `orders.csv`
- Network access to Maven Central (the Iceberg runtime jar is downloaded at session start)
- S3 credentials available as environment variables (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`, `AWS_S3_ENDPOINT`)
- The dbt lab output in `silver/dbt/` (`users.parquet`, `orders.parquet`) for the final comparison

## Environment and setup

The `vscode-pyspark` image ships **Spark 4.3.0 (Hadoop 3.5.0)**, but Iceberg 1.11.0 only supports Spark 3.4 to 4.1 (see the Iceberg multi-engine support table). With the image's Spark, the Iceberg catalog fails to load with `IncompatibleClassChangeError: class org.apache.iceberg.spark.source.SparkView can not implement org.apache.spark.sql.connector.catalog.View`.

The fix is to run PySpark 4.1 from a separate virtual environment, ignoring the image's `SPARK_HOME`:

```bash
# Isolated environment with PySpark 4.1 (leaves /opt/spark untouched)
uv venv ~/work/spark41
uv pip install --python ~/work/spark41/bin/python "pyspark>=4.1,<4.2"

# Start Python without the Spark 4.3 of the image, then create the session
export LAB_BUCKET_NAME="$KUBERNETES_NAMESPACE"
env -u SPARK_HOME -u PYTHONPATH ~/work/spark41/bin/python -i ~/work/spark_session.py
```

The session script reads the Hadoop version bundled with PySpark so that `hadoop-aws` matches it exactly, then declares S3A and the Iceberg catalog:

```python
import os, re
import pyspark
from pyspark.sql import SparkSession

BUCKET = os.environ["KUBERNETES_NAMESPACE"]
jars_dir = os.path.join(os.path.dirname(pyspark.__file__), "jars")
HADOOP = re.search(r"hadoop-client-runtime-([0-9.]+)\.jar", " ".join(os.listdir(jars_dir))).group(1)

spark = (
    SparkSession.builder
    .appName("lab-silver-pyspark")
    .master("local[*]")
    .config("spark.jars.packages", f"org.apache.hadoop:hadoop-aws:{HADOOP},"
                                   "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0")
    .config("spark.hadoop.fs.s3a.endpoint", f"https://{os.environ['AWS_S3_ENDPOINT']}")
    .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
    .config("spark.hadoop.fs.s3a.session.token", os.environ["AWS_SESSION_TOKEN"])
    .config("spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.lab", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.lab.type", "hadoop")
    .config("spark.sql.catalog.lab.warehouse", f"s3a://{BUCKET}/warehouse")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
```

> The Iceberg artifact name depends on the Spark and Scala versions
> (`iceberg-spark-runtime-<spark>_<scala>`). Adjust it if your environment differs.

## Results

The generators use a fixed seed (`Faker.seed(42)`), so the bronze data is identical on every run. With the default arguments (50 users, 0 to 100 orders per user), they produce:

| Check | Result |
|-------|--------|
| Users in bronze and silver | 50 |
| Orders in bronze | 2,829 (`orders.csv` is 331,568 bytes) |
| Orders after adding 3 duplicates on purpose | 2,832 |
| Orders after window deduplication | 2,829 |
| Sum of `quantity` | 8,615 |
| Users without a city | 6, all military addresses (`AA` 1, `AE` 3, `AP` 2) |

The dbt and Spark silver layers both contain 2,829 orders with a quantity sum of 8,615, and 50 users. The figures of 5,000 orders in the lab text are examples, not the output of the default generator.

## Issues encountered

- **Empty bronze files.** Regenerating the CSV files with `uv run dataset-orders -o csv > orders.csv` creates the file before the command runs. When the generator could not start (wrong directory), the redirection left an empty file, and uploading it overwrote the good object in `bronze/` with 0 bytes. Spark then inferred an empty schema (`Relation [] csv`) and `select("address")` failed. Lesson: generate into a temporary file, check its size, then upload.
- **Iceberg jar loaded but not usable.** `ClassNotFoundException: org.apache.iceberg.spark.SparkCatalog` appeared when a second session was created in the same Python process: after `spark.stop()`, the JVM is reused and the new `spark.jars` setting is ignored. Restarting Python fixes it. The `IncompatibleClassChangeError` described above then showed the real problem, the Spark 4.3 / Iceberg 1.11 mismatch.
- **Version alignment.** `hadoop-aws` must have the same version as the Hadoop libraries bundled with PySpark (3.4.2 here).

## Questions

### The credentials are temporary. What happens to a running Spark job if the service is restarted mid-lab, and why?

The session is lost with the service, because the JVM and its state live in the pod. A new session needs the new credentials. Even without a restart, the access key, secret key and session token are read from the environment when the session is created and stored in the Hadoop configuration, so they are never refreshed. Once the STS token expires, every S3 request of a long-running job fails with an authorization error.

### Why does a plain `SimpleAWSCredentialsProvider` fail here, while it worked in setups without a session token?

STS credentials are made of three values: the access key, the secret key and a session token. `SimpleAWSCredentialsProvider` only uses the first two, so requests are signed without the token and the storage rejects them. `TemporaryAWSCredentialsProvider` also sends the session token.

### Explain the output of the code that was just run (users per state).

The query groups the silver users by `state` and counts those whose `city` is NULL. Only the military codes (`AA`, `AE`, `AP`) have missing cities, 6 users in total, because their second address line has no `city, ST zip` form. For every other state, `missing_city` is 0, so the parsing works.

### Compare the DataFrame and SQL cells. Which one would you choose for a one-off exploration, and which for a model reused by several colleagues?

Both compile to the same Catalyst plan, so performance is identical and the choice is about usability. For a one-off exploration, Spark SQL on a temporary view is faster to write and read. For a model reused by colleagues, I would prefer DataFrame code in functions of a versioned module: it can be parameterized, unit-tested and composed. SQL files are just as valid if the team is SQL-first and they are versioned and tested.

### `regexp_extract()` returned an empty string instead of `NULL` on no match. Where else in this notebook could that same behavior silently produce a wrong result if left unhandled?

The `state` and `zip_code` columns use the same function, so they would also hold empty strings on a non-matching address. A `groupBy("state")` would create a bucket of empty strings instead of excluding them, `count("city")` would count empty values, `IS NULL` checks such as the `missing_city` column would return 0, and a join on these columns would match empty strings together. In this dataset every address matches the state/zip pattern, so only `city` needed the fix, but the risk exists for any extracted column.

### List the objects written under `silver/users.parquet/`. How many part-files are there, and why?

Spark writes one part-file per partition of the DataFrame at write time, plus a `_SUCCESS` marker, so the output is a directory and not a single object. The number of files therefore depends on how the data was partitioned, which is itself driven by the input splits and by the shuffles (the window deduplication of the orders).

### `coalesce(1)` before `.write` would produce a single file. What do you lose by doing that on a larger dataset?

The write is performed by a single task, so there is no parallelism: all the data goes through one executor, which can run out of memory and is slow. A failure restarts the whole write, and downstream readers can no longer read the dataset in parallel from several files.

### Compare `silver/orders.parquet/` and `warehouse/silver/orders/`. Which files hold the data, and which ones describe the table?

In both cases the data is in Parquet files (`part-*.parquet` in the first case, `data/*.parquet` in the second). Only the Iceberg directory also has `metadata/`: `v1.metadata.json` (schema, snapshots, current snapshot), manifest files (`*-m0.avro`, listing the data files with statistics), manifest lists (`snap-*.avro`) and `version-hint.text` (current version). The Parquet directory is only a set of files with no description.

### A second job overwrites the Parquet directory while a query is reading it. What does the reader see? What changes with an Iceberg table?

With a plain directory there is no isolation: the reader can list files that are then deleted, mix old and new files, or fail with a missing-file error. With Iceberg, the reader works on the snapshot that was current when the query started, so it sees a consistent table. The overwrite creates a new snapshot and becomes visible all at once when the metadata pointer is updated.

### With this catalog, the pointer to the current version of a table is a file in the bucket. What can go wrong if two jobs commit at the same time, and what would a catalog service add?

Object storage has no atomic rename or compare-and-swap that the Hadoop catalog can rely on. Two jobs could both write a new metadata version and one could overwrite the other, losing a commit or leaving the table inconsistent. A catalog service (REST, Hive Metastore, Glue, Nessie...) performs the update of the pointer atomically, detects conflicting commits, makes the tables discoverable by every engine, and can add access control.

### What differs between the two schemas? Spark has no `UUID` type: what did you do about it, and what is the consequence for the consumers of the silver layer?

The identifiers (`order_id`, `user_id`) were cast to `string` in Spark, whereas dbt/DuckDB stores them as `UUID`. The `ordered_at` column also differs: the DuckDB model uses a `TIMESTAMP WITH TIME ZONE`, while the Spark timestamp has no explicit zone and follows the session time zone. Consumers get a text identifier (36 bytes instead of 16, no format validation) and must cast it back to join with typed UUIDs.

### Compare the output layout: one object per model with dbt, one directory of part-files with Spark. Which one is easier for a consumer to read? Which one scales?

A single object is easier to read: one path, no glob. A directory of part-files needs a pattern such as `*.parquet` and is read as a dataset. The directory scales better, because many tasks write and read files in parallel and the data can be partitioned, whereas a single file is a bottleneck.

### The dbt lab validates the silver layer with the `unique`, `not_null`, `accepted_values` and `relationships` tests. What did this lab use instead, and what would you need to write to get the same guarantees?

This lab only used `assert` statements on row counts and column names. To match dbt, one would write explicit checks: duplicates with `groupBy().count()`, nulls with `filter(isNull)`, accepted values with `isin`, and foreign keys with a `left_anti` join, then fail the job when any returns rows. A data-quality library (Great Expectations, Soda, Deequ) packages these.

### `ref()` and `source()` give dbt the dependency graph of the models. What plays this role in the notebook?

Nothing explicit: the dependencies are the Python variables and temporary views, and the execution order is the order in which the cells are run. There is no lineage, no automatic ordering and no documentation. An orchestrator (Airflow, Dagster) or a framework would be needed to describe and enforce it.

### Compare the time to build the silver layer with `dbt build` and with the cells of this lab. Why are these numbers not directly comparable?

dbt creates views (the SQL runs lazily when queried) and tests, whereas the Spark cells execute and write the data. Spark also pays for the JVM and session startup, the Maven download of the jars and the S3 access, while DuckDB is embedded. With a dataset this small, the fixed costs dominate over the actual processing, so the comparison says nothing about behavior at scale.

### For each of these cases, would you choose dbt with DuckDB or Spark: a daily batch of 10 GB, a daily batch of 10 TB, a team of analysts who only know SQL?

10 GB: dbt with DuckDB, since a single machine handles it and there is no cluster to operate. 10 TB: Spark, because the data and the shuffles exceed one node and need a distributed engine. A team of analysts who only know SQL: dbt, which is SQL-first with tests and documentation (Spark SQL is also possible, but the surrounding tooling is heavier).

## Key concepts illustrated

- **Explicit S3A configuration** is required for temporary credentials, since the default provider ignores the session token.
- **`regexp_extract()` returns an empty string, not NULL**, on no match. It must be converted explicitly to avoid silent errors in later aggregations.
- **Window functions are wide transformations**: `partitionBy()` triggers a shuffle.
- **Parquet vs. Iceberg**: a Parquet output is a directory of part-files; an Iceberg table adds metadata, snapshots, and atomic commits.
- **`inferSchema` is only suitable for small datasets**; define schemas explicitly in production.
- **Versions must match**: the Iceberg runtime jar must target the Spark and Scala versions, and `hadoop-aws` must match the bundled Hadoop version.

## Validation

- Row counts are asserted after each write (Parquet and Iceberg) against the source DataFrames: 50 users and 2,829 orders.
- DuckDB queries compare row counts and quantity sums between the dbt and Spark outputs.
- DuckDB `DESCRIBE` is used to compare schemas (notably `order_id` and `ordered_at`, since Spark has no `UUID` type).

# Lab 8 Explore Iceberg tables with Spark

This lab explores how an Iceberg table is stored and how it evolves, using the `lab.silver.orders` and `lab.silver.users` tables created in Lab 7. It uses the same session setup (PySpark 4.1.4, Iceberg 1.11.0, Hadoop catalog in `s3a://<bucket>/warehouse`).

## What was done

1. **Clean start**: dropped the existing orders table with `DROP TABLE ... PURGE` and recreated it from `silver/spark/orders.parquet` with `writeTo(...).createOrReplace()`, so that the snapshot history starts from a single snapshot.
2. **Query the table through the catalog**: `lab.silver.orders` returns 2,829 orders and a quantity sum of 8,615.
3. **Inspect the files** on S3: `data/` (Parquet), `metadata/` (`v1.metadata.json`, manifests, manifest lists) and `version-hint.text`.
4. **Explore metadata tables**: `lab.silver.orders.snapshots` and `lab.silver.orders.files`.
5. **Create a second snapshot**: appended 3 existing orders with new `order_id` values (`uuid()`), giving 2,832 rows and 2 snapshots.
6. **Time travel**: `VERSION AS OF <first snapshot id>` returns 2,829 rows, the current table returns 2,832.
7. **Schema evolution**: `ALTER TABLE ... ADD COLUMN source STRING`, then inserted a row using the new column (2,833 rows). The duplicated `order_id` of that row is intentional in the lab.
8. **Compared Iceberg with the plain Parquet directory** of Lab 7.

## Questions

### Which files contain the actual rows? Which files describe the table? Why does an Iceberg table need more than the Parquet files?

The rows are in `data/*.parquet`. The `metadata/` directory describes the table: `v1.metadata.json` (schema, partition spec, snapshots), manifest files (the list of data files with their statistics) and manifest lists (`snap-*.avro`, one per snapshot). Parquet files alone cannot tell which files belong to the current version, what the schema history is, or which write is complete. Iceberg needs this metadata for atomic commits, snapshots, schema evolution and efficient file pruning without listing the directory.

### How many snapshots does the table currently have? How many data files belong to the current table? What does the `snapshots` table contain that the Parquet files do not?

After the clean start, the table has one snapshot, and two after the append. The `files` table lists the data files of the current snapshot with their record counts and sizes. The `snapshots` table adds information that Parquet files do not carry: the snapshot id, its parent, the timestamp, the operation (for example `append`), the path of the manifest list and a summary of the changes.

### How many snapshots are there now? Did the original Parquet files disappear? Why does Iceberg create a new snapshot instead of simply replacing the table?

There are 2 snapshots. The original Parquet files did not disappear: the first snapshot still references them, and the append only added new files. A new snapshot makes each write atomic and immutable, keeps the history for time travel and rollback, and lets concurrent readers continue on a consistent version.

### What does time travel read? Why can Iceberg access an older version without making a complete copy of the table? What would happen if the old snapshot's files were physically deleted?

Time travel reads the manifest list of the chosen snapshot, hence the data files it references. No copy is needed because snapshots share the same immutable data files: a new snapshot only adds or removes references. If the old files were physically deleted (for example by snapshot expiration), querying that snapshot would fail with missing-file errors, so deletion is done through Iceberg's expire-snapshots procedure.

### Did the existing Parquet files have to be rewritten? Where is the new schema recorded? Why is schema evolution a table-level operation rather than simply changing a Parquet file?

The existing files were not rewritten: adding a column is a metadata-only change. The new schema is recorded in a new `metadata.json` version. Iceberg tracks columns by id, not by name or position, so old files are read with the new column as `NULL`. The schema belongs to the table, shared by all its files and its history, and a single Parquet file cannot describe this.

### Which one is simply a collection of Parquet files? Which one has table metadata and snapshots?

`silver/spark/orders.parquet/` is a collection of Parquet files; `warehouse/silver/orders/` has table metadata and snapshots in addition to its data files.

### How would you safely replace a Parquet directory while another query is reading it?

Write the new data to a new directory (or a new versioned path), then switch the consumers to it, instead of overwriting in place. Object storage has no atomic rename, so the switch needs a pointer (a table, a config, a catalog entry) that is updated after the write is complete.

### How does Iceberg make the table state visible atomically? Why is a catalog needed once several engines share the same Iceberg table?

Iceberg writes the data and metadata files first, then commits by updating the pointer to the current metadata file in one operation, so readers see either the old or the new state, never a partial one. When several engines (Spark, Trino, Flink...) write to the same table, they need a common authority that stores this pointer, performs the atomic swap and resolves conflicts. That is the role of the catalog.

## Exercises

1. **Users table**: created `lab.silver.users` from `silver/spark/users.parquet` (50 rows).
2. **Append and snapshots**: appended 3 new users (`uuid()` as `user_id`, modified `username` and `email` to keep them unique), giving 53 rows and a second snapshot.
3. **Time travel**: `VERSION AS OF` the first snapshot returns 50 users, the current table returns 53.
4. **Schema evolution**: added a `country` column and inserted 2 new users with `country = 'US'` (55 rows). The older rows have `country = NULL`.
5. **S3 layout**: both tables have the same structure (`data/` and `metadata/`), but the orders table has more data and metadata files because it went through more commits.
6. **Parquet, Iceberg and the catalog**:
   - **Parquet** is a columnar *file format*: it stores rows and a per-file schema, but nothing about the table.
   - **Iceberg** is a *table format* built on top of data files such as Parquet. It adds metadata (schema history, manifests, snapshots) that provide atomic commits, time travel and schema evolution.
   - An **Iceberg catalog** is the service or location that maps a table name to its current metadata file and performs the atomic update of that pointer. It lets several engines share the same tables safely.
