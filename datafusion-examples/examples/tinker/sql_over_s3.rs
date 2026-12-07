// Write a couple of Parquet tables into a local Garage (S3-compatible) bucket,
// register them as tables, and run SQL over them.
//
// Expects:
//   GARAGE_ACCESS_KEY_ID / GARAGE_SECRET_ACCESS_KEY   key with RW on the bucket
//   GARAGE_ENDPOINT  (default http://localhost:3900)
//   GARAGE_BUCKET    (default datafusion-tinker)
//   GARAGE_REGION    (default garage, must match `s3_region` in garage.toml)

use std::env;
use std::sync::Arc;

use arrow::array::{ArrayRef, Date32Array, Float64Array, Int32Array, StringArray};
use arrow::record_batch::RecordBatch;
use arrow::util::pretty::pretty_format_batches;
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::error::{DataFusionError, Result};
use datafusion::prelude::*;
use object_store::aws::AmazonS3Builder;
use url::Url;

pub async fn sql_over_s3() -> Result<()> {
    let var = |k: &str, default: &str| env::var(k).unwrap_or_else(|_| default.into());
    let required = |k: &str| {
        env::var(k).map_err(|_| DataFusionError::Configuration(format!("{k} is not set")))
    };

    let endpoint = var("GARAGE_ENDPOINT", "http://localhost:3900");
    let bucket = var("GARAGE_BUCKET", "datafusion-tinker");
    let region = var("GARAGE_REGION", "garage");

    // Garage serves path-style requests (`http://host:3900/<bucket>/<key>`),
    // which is what the builder uses once a custom endpoint is set.
    let store = AmazonS3Builder::new()
        .with_endpoint(&endpoint)
        .with_region(&region)
        .with_bucket_name(&bucket)
        .with_access_key_id(required("GARAGE_ACCESS_KEY_ID")?)
        .with_secret_access_key(required("GARAGE_SECRET_ACCESS_KEY")?)
        .with_allow_http(true)
        .build()?;

    let ctx = SessionContext::new();
    let root = format!("s3://{bucket}");
    ctx.register_object_store(&Url::parse(&root).unwrap(), Arc::new(store));

    // Seed: one file per table at a fixed key, so re-running overwrites
    // instead of appending duplicate rows.
    for (table, batch) in [("customers", customers()), ("orders", orders())] {
        let path = format!("{root}/{table}/data.parquet");
        ctx.read_batch(batch)?
            .write_parquet(
                &path,
                DataFrameWriteOptions::new().with_single_file_output(true),
                None,
            )
            .await?;
        println!("wrote {path}");
    }

    for table in ["customers", "orders"] {
        ctx.register_parquet(
            table,
            format!("{root}/{table}/"),
            ParquetReadOptions::default(),
        )
        .await?;
    }

    let queries = [
        "SELECT * FROM customers ORDER BY id",
        "SELECT country, count(*) AS customers FROM customers \
         GROUP BY country ORDER BY customers DESC, country",
        "SELECT c.name, count(o.id) AS orders, sum(o.amount) AS total \
         FROM customers c LEFT JOIN orders o ON o.customer_id = c.id \
         GROUP BY c.name ORDER BY total DESC NULLS LAST",
        "SELECT date_trunc('month', order_date) AS month, \
                round(sum(amount), 2) AS revenue \
         FROM orders GROUP BY 1 ORDER BY 1",
        "EXPLAIN SELECT name FROM customers WHERE country = 'UG'",
    ];

    for sql in queries {
        println!("\n>>> {sql}");
        let batches = ctx.sql(sql).await?.collect().await?;
        println!("{}", pretty_format_batches(&batches)?);
    }

    Ok(())
}

fn customers() -> RecordBatch {
    RecordBatch::try_from_iter(vec![
        (
            "id",
            Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5])) as ArrayRef,
        ),
        (
            "name",
            Arc::new(StringArray::from(vec![
                "Amina", "Brian", "Cissy", "Dan", "Esther",
            ])),
        ),
        (
            "country",
            Arc::new(StringArray::from(vec!["UG", "KE", "UG", "TZ", "UG"])),
        ),
    ])
    .unwrap()
}

fn orders() -> RecordBatch {
    // Days since 1970-01-01: 2026-10-03, 10-17, 11-02, 11-20, 12-01, 12-05.
    let dates = vec![20729, 20743, 20759, 20777, 20788, 20792];
    RecordBatch::try_from_iter(vec![
        (
            "id",
            Arc::new(Int32Array::from(vec![10, 11, 12, 13, 14, 15])) as ArrayRef,
        ),
        (
            "customer_id",
            Arc::new(Int32Array::from(vec![1, 2, 1, 5, 2, 1])),
        ),
        (
            "amount",
            Arc::new(Float64Array::from(vec![
                120.5, 250.0, 75.25, 300.0, 60.0, 42.0,
            ])),
        ),
        ("order_date", Arc::new(Date32Array::from(dates))),
    ])
    .unwrap()
}
