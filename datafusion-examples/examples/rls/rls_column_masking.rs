
use arrow::datatypes::{Field, Schema};
use datafusion::catalog::MemTable;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::config::ConfigOptions;
use datafusion::logical_expr::{LogicalPlan, LogicalPlanBuilder};
use datafusion::optimizer::AnalyzerRule;
use datafusion::{arrow::datatypes::DataType};
use std::sync::Arc;

use arrow::array::{Date32Array, Int32Array, StringArray} ;
use arrow::record_batch::RecordBatch;
use datafusion::error::Result;
use datafusion::prelude::*;

// Helper to build a partition of patient rows over an inclusive ID range
fn build_patient_batch(schema: &Arc<Schema>, start_id: i32, end_id: i32) -> Result<RecordBatch> {
    let first_names = [
        "Alice", "Bob", "Carol", "David", "Emma", "Frank", "Grace", "Henry", "Ivy", "Jack",
    ];
    let last_names = [
        "Johnson", "Smith", "Davis", "Lee", "Brown", "Wilson", "Taylor", "Anderson", "Thomas",
        "Moore",
    ];
    let kin_names = [
        "Mark", "Linda", "Grace", "Paul", "Sarah", "Daniel", "Rachel", "Steven", "Laura", "Kevin",
    ];

    let mut ids = Vec::new();
    let mut ssns = Vec::new();
    let mut names = Vec::new();
    let mut dobs = Vec::new();
    let mut next_of_kins = Vec::new();

    for id in start_id..=end_id {
        let idx = (id - 1) as usize;
        let first = first_names[idx % first_names.len()];
        let last = last_names[(idx / first_names.len()) % last_names.len()];
        let kin_first = kin_names[(idx * 3) % kin_names.len()];

        // Generate a distinct SSN-formatted string (e.g., 100-00-0001)
        let ssn = format!(
            "{:03}-{:02}-{:04}",
            100 + (id / 10000),
            (id / 100) % 100,
            id % 10000
        );

        // Date32 days since 1970-01-01 (roughly 1975 to 2005)
        let dob_days = 1826 + (idx as i32) * 110;

        // Every 7th patient has no recorded next of kin (NULL in SQL)
        let kin = if id % 7 == 0 {
            None
        } else {
            Some(format!("{kin_first} {last}"))
        };

        ids.push(id);
        ssns.push(ssn);
        names.push(format!("{first} {last}"));
        dobs.push(Some(dob_days));
        next_of_kins.push(kin);
    }

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int32Array::from(ids)),
            Arc::new(StringArray::from(ssns)),
            Arc::new(StringArray::from(names)),
            Arc::new(Date32Array::from(dobs)),
            Arc::new(StringArray::from(next_of_kins)),
        ],
    )   .map_err(datafusion::error::DataFusionError::from)?;

    Ok(batch)
}

// create local session context with an in-memory patients table of 100 rows
fn create_context() -> Result<SessionContext> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("ssn", DataType::Utf8, false),
        Field::new("name", DataType::Utf8, false),
        Field::new("date_of_birth", DataType::Date32, false),
        Field::new("next_of_kin", DataType::Utf8, true),
    ]));

    // Split 100 patients across two partitions (60 rows and 40 rows)
    let batch = build_patient_batch(&schema, 1, 100)?;
    let rule = Arc::new(RlsRule{
        table_name: "patients".to_string(),
        rls_expr:  col("name").like(lit("%Smith%"))
    });

    let ctx = SessionContext::new();
    ctx.add_analyzer_rule(Arc::clone(&rule) as _);

    let provider = MemTable::try_new(schema, vec![vec![batch]])?;
    ctx.register_table("patients", Arc::new(provider))?;
    Ok(ctx)
}

pub async fn rls_column_masking() -> Result<()> {
    let ctx = create_context()?;

     let sql_df = ctx
            .sql(&format!("SELECT * FROM patients"))
            .await?;
        sql_df.show().await?;

    Ok(())
}

#[derive(Debug)]
struct RlsRule {
    table_name: String,
    rls_expr: Expr
}

impl AnalyzerRule for RlsRule {
    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        let transformed_plan = plan.transform(|plan| {
            if is_table_scan(&plan, &self.table_name) {
                let filter = LogicalPlanBuilder::from(plan)
                    .filter(self.rls_expr.clone())?
                    .build()?;

                Ok(Transformed::yes(filter))
            } else {
                Ok(Transformed::no(plan))
            }
        })?;

        Ok(transformed_plan.data)
    }

    fn name(&self) -> &str {
        "rls_analyzer_rule"
    }
}

fn is_table_scan(plan: &LogicalPlan, table_name: &str) -> bool {
    if let LogicalPlan::TableScan(scan) = plan {
        scan.table_name.table() == table_name
    } else {
        false
    }
}

