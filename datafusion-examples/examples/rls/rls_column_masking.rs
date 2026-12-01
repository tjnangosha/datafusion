// in this file, we implement simple Row Level Security(RLS) and column masking
// semantics for  a principal that authenticates with a token 

use arrow::util::pretty::pretty_format_batches;
use datafusion::common::{DFSchema, plan_err, ScalarValue};
use datafusion::common::tree_node::{Transformed};
use datafusion::config::ConfigOptions;
use datafusion::execution::{FunctionRegistry, SessionStateBuilder};
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::{ColumnarValue, ExprSchemable, LogicalPlan, LogicalPlanBuilder, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TableScan, TableScanBuilder, Volatility};
use datafusion::optimizer::AnalyzerRule;
use datafusion::{arrow::datatypes::DataType};
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use arrow::array::{ArrayRef, BooleanArray, Int32Array, Int64Array, StringArray} ;
use arrow::record_batch::RecordBatch;
use datafusion::error::{DataFusionError, Result};
use datafusion::prelude::*;

pub async fn rls_column_masking() -> Result<()> {
    let base = SessionContext::new();
    base.register_batch("customers", customers())?;
    base.register_batch("orders", orders())?;

    let policies: PolicyCatalog = HashMap::from([
        (
            "customers",
            TablePolicy {
                rls_enabled: true,
                row_policies: vec![
                    RowPolicy {
                        name: "tenant_isolation",
                        kind: PolicyKind::Permissive,
                        to_roles: vec!["analyst", "support"],
                        using: "org_id = current_org_id()",
                    },
                    RowPolicy {
                        name: "hide_deleted",
                        kind: PolicyKind::Restrictive,
                        to_roles: vec![], // PUBLIC
                        using: "NOT deleted",
                    },
                ],
                masks: vec![
                    ColumnMask {
                        column: "phone",
                        unless_roles: vec!["pii_reader"],
                        mask: "concat('***-***-', right(phone, 4))",
                    },
                    ColumnMask {
                        column: "ssn",
                        unless_roles: vec![],
                        mask: "'XXX-XX-XXXX'",
                    },
                ],
            },
        ),
        // `orders` deliberately has no RLS: Postgres semantics, opt-in only.
    ]);

    let principal =
        |user: &str, org: Option<&str>, roles: &[&str], bypass: bool| Principal {
            user_id: user.into(),
            org_id: org.map(Into::into),
            roles: roles.iter().map(|r| r.to_string()).collect(),
            bypass_rls: bypass,
        };

    let auth = TokenAuthenticator {
        tokens: HashMap::from([
            ("tok_alice".into(), principal("alice", Some("east"), &["analyst"], false)),
            ("tok_bob".into(), principal("bob", Some("west"), &["analyst"], false)),
            (
                "tok_carol".into(),
                principal("carol", Some("east"), &["support", "pii_reader"], false),
            ),
            ("tok_dana".into(), principal("dana", Some("east"), &[], false)),
            ("tok_etl".into(), principal("etl-service", None, &["etl"], true)),
        ]),
    };

    let gw = Gateway { base, auth, policies };

    let requests = [
        ("tok_alice", "SELECT * FROM customers ORDER BY id"),
        ("tok_bob", "SELECT * FROM customers ORDER BY id"),
        ("tok_carol", "SELECT * FROM customers ORDER BY id"),
        ("tok_dana", "SELECT * FROM customers ORDER BY id"),
        ("tok_etl", "SELECT * FROM customers ORDER BY id"),
        ("tok_alice", "SELECT name FROM customers WHERE org_id = 'west'"),
        (
            "tok_alice",
            "SELECT o.id, o.amount FROM orders o \
             WHERE o.customer_id IN (SELECT id FROM customers) ORDER BY o.id",
        ),
        ("tok_alice", "SELECT count(*) AS all_orders FROM orders"),
        (
            "tok_alice",
            "SELECT current_user_id(), current_org_id(), \
             current_user_has_role('analyst') AS analyst, \
             current_user_has_role('pii_reader') AS pii",
        ),
        ("tok_alice", "EXPLAIN SELECT name FROM customers WHERE id > 1"),
        // Side channel: 'Brian' is in org west, invisible to alice. If the
        // user predicate runs on rows the policy should have removed, the
        // division error tells her he exists.
        (
            "tok_alice",
            "SELECT count(*) FROM customers \
             WHERE 1 / (CASE WHEN name = 'Brian' THEN 0 ELSE 1 END) = 1",
        ),
        (
            "tok_alice",
            "SELECT count(*) FROM customers \
             WHERE 1 / (CASE WHEN name = 'Nobody' THEN 0 ELSE 1 END) = 1",
        ),
        ("tok_alice", "SET datafusion.execution.batch_size = 1"),
        ("tok_alice", "CREATE TABLE stolen AS SELECT * FROM customers"),
        ("tok_mallory", "SELECT * FROM customers"),
    ];

    for (token, sql) in requests {
        println!("\n>>> [{token}] {sql}");
        match gw.handle(token, sql).await {
            Ok(batches) => println!("{}", pretty_format_batches(&batches)?),
            Err(e) => println!("ERROR: {e}"),
        }
    }

    Ok(())
}


#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Principal {
    pub user_id: String,
    pub org_id: Option<String>,
    pub roles: BTreeSet<String>,
    /// Postgres `BYPASSRLS`: row policies are skipped. Masks still apply.
    pub bypass_rls: bool,
}

impl Principal {
    fn has_any_role(&self, roles: &[&str]) -> bool {
        roles.iter().any(|r| self.roles.contains(*r))
    }
}

// opaque tokens
pub struct TokenAuthenticator {
    tokens: HashMap<String, Principal>,
}

impl TokenAuthenticator {
    fn authenticate(&self, bearer: &str) -> Result<Principal> {
        self.tokens.get(bearer).cloned().ok_or_else(|| {
            DataFusionError::Execution("401 Unauthorized: unknown token".into())
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PolicyKind {
    Permissive,
    Restrictive,
}

// `CREATE POLICY <name> ON <table> AS <kind> TO <roles> USING (<using>)`
#[derive(Debug, Clone)]
pub struct RowPolicy {
    pub name: &'static str,
    pub kind: PolicyKind,
    /// Empty means `TO PUBLIC`.
    pub to_roles: Vec<&'static str>,
    pub using: &'static str,
}

/// Replace `column` with `mask` unless the principal holds one of
/// `unless_roles`. The mask is evaluated against the real row, so it can keep
/// part of the value (e.g. the last four digits).
#[derive(Debug, Clone)]
pub struct ColumnMask {
    pub column: &'static str,
    pub unless_roles: Vec<&'static str>,
    pub mask: &'static str,
}

#[derive(Debug, Clone, Default)]
pub struct TablePolicy {
    /// `ALTER TABLE ... ENABLE ROW LEVEL SECURITY`. Without it, row policies
    /// are ignored, exactly like Postgres.
    pub rls_enabled: bool,
    pub row_policies: Vec<RowPolicy>,
    pub masks: Vec<ColumnMask>,
}

pub type PolicyCatalog = HashMap<&'static str, TablePolicy>;

/// A table's policy resolved for one principal: at most one predicate and a
/// set of column replacements, both already parsed into `Expr`s.
#[derive(Debug, Default)]
struct CompiledPolicy {
    row_filter: Option<Expr>,
    masks: HashMap<String, Expr>,
}

fn compile_policy(
    table: &str,
    policy: &TablePolicy,
    principal: &Principal,
    schema: &DFSchema,
    parse: &dyn Fn(&str) -> Result<Expr>,
) -> Result<CompiledPolicy> {
    let applies =
        |p: &&RowPolicy| p.to_roles.is_empty() || principal.has_any_role(&p.to_roles);

    let row_filter = if policy.rls_enabled && !principal.bypass_rls {
        let permissive = policy
            .row_policies
            .iter()
            .filter(|p| p.kind == PolicyKind::Permissive)
            .filter(applies)
            .map(|p| parse(p.using))
            .collect::<Result<Vec<_>>>()?;
        let restrictive = policy
            .row_policies
            .iter()
            .filter(|p| p.kind == PolicyKind::Restrictive)
            .filter(applies)
            .map(|p| parse(p.using))
            .collect::<Result<Vec<_>>>()?;

        // Default deny: RLS on and nothing permits this principal.
        let mut pred = permissive
            .into_iter()
            .reduce(Expr::or)
            .unwrap_or_else(|| lit(false));
        for r in restrictive {
            pred = pred.and(r);
        }
        if pred.get_type(schema)? != DataType::Boolean {
            let names: Vec<_> = policy.row_policies.iter().map(|p| p.name).collect();
            return plan_err!("row policies {names:?} on '{table}' are not boolean");
        }
        Some(pred)
    } else {
        None
    };

    let mut masks = HashMap::new();
    for m in &policy.masks {
        if principal.has_any_role(&m.unless_roles) {
            continue;
        }
        let (_, field) = schema.qualified_field_with_unqualified_name(m.column)?;
        let mut expr = parse(m.mask)?;
        if expr.get_type(schema)? != *field.data_type() {
            expr = cast(expr, field.data_type().clone());
        }
        masks.insert(m.column.to_string(), expr);
    }

    Ok(CompiledPolicy { row_filter, masks })
}

#[derive(Debug)]
struct RowLevelSecurity {
    policies: HashMap<String, CompiledPolicy>,
}

impl RowLevelSecurity {
    fn rewrite_scan(&self, scan: TableScan) -> Result<Transformed<LogicalPlan>> {
        // Demo shortcut: match on the bare table name. A real gateway should
        // resolve catalog.schema.table so `public.customers` can't slip past.
        let Some(policy) = self.policies.get(scan.table_name.table()) else {
            return Ok(Transformed::no(LogicalPlan::TableScan(scan)));
        };

        // Output columns the rest of the plan expects from this scan.
        let output_cols: Vec<Column> = scan.projected_schema.columns();

        // Re-scan with no projection so the policy can read columns the
        // query did not ask for (e.g. org_id under `SELECT name`).
        let full_scan =
            TableScanBuilder::new(scan.table_name.clone(), Arc::clone(&scan.source))
                .with_filters(scan.filters.clone())
                .build()?;
        let mut builder = LogicalPlanBuilder::from(LogicalPlan::TableScan(full_scan));
        if let Some(pred) = &policy.row_filter {
            builder = builder.filter(pred.clone())?;
        }
        if scan.fetch.is_some() || scan.skip.is_some() {
            builder = builder.limit(scan.skip.unwrap_or(0), scan.fetch)?;
        }

        // Masks replace the column under its original qualified name, so
        // everything above (filters, joins, aggregates) only sees masked values.
        let projection = output_cols
            .into_iter()
            .map(|c| match policy.masks.get(&c.name) {
                Some(mask) => mask.clone().alias_qualified(c.relation.clone(), &c.name),
                None => Expr::Column(c),
            })
            .collect::<Vec<_>>();

        Ok(Transformed::yes(builder.project(projection)?.build()?))
    }
}

impl AnalyzerRule for RowLevelSecurity {
    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        // `_with_subqueries`: scans inside IN / EXISTS / scalar subqueries live
        // in expressions, not plan inputs, and a plain transform skips them.
        plan.transform_up_with_subqueries(|node| match node {
            LogicalPlan::TableScan(scan) => self.rewrite_scan(scan),
            other => Ok(Transformed::no(other)),
        })
        .map(|t| t.data)
    }

    fn name(&self) -> &str {
        "row_level_security"
    }
}

// 4. Identity SQL functions, bound to the request's principal
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum IdentityFn {
    UserId,
    OrgId,
    HasRole,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct IdentityUdf {
    kind: IdentityFn,
    principal: Arc<Principal>,
    signature: Signature,
}

impl IdentityUdf {
    fn udf(kind: IdentityFn, principal: Arc<Principal>) -> ScalarUDF {
        let signature = match kind {
            IdentityFn::HasRole => Signature::string(1, Volatility::Stable),
            _ => Signature::nullary(Volatility::Stable),
        };
        ScalarUDF::new_from_impl(Self {
            kind,
            principal,
            signature,
        })
    }

    fn value(&self) -> ScalarValue {
        match self.kind {
            IdentityFn::UserId => ScalarValue::Utf8(Some(self.principal.user_id.clone())),
            IdentityFn::OrgId => ScalarValue::Utf8(self.principal.org_id.clone()),
            IdentityFn::HasRole => unreachable!("has_role takes an argument"),
        }
    }
}

impl ScalarUDFImpl for IdentityUdf {
    fn name(&self) -> &str {
        match self.kind {
            IdentityFn::UserId => "current_user_id",
            IdentityFn::OrgId => "current_org_id",
            IdentityFn::HasRole => "current_user_has_role",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(match self.kind {
            IdentityFn::HasRole => DataType::Boolean,
            _ => DataType::Utf8,
        })
    }

    /// Fold to a literal at plan time. `org_id = 'east'` can then be pushed
    /// into scans and remote sources; `org_id = current_org_id()` cannot.
    fn simplify(
        &self,
        args: Vec<Expr>,
        _info: &SimplifyContext,
    ) -> Result<ExprSimplifyResult> {
        if self.kind != IdentityFn::HasRole {
            return Ok(ExprSimplifyResult::Simplified(Expr::Literal(
                self.value(),
                None,
            )));
        }
        if let Some(Expr::Literal(v, _)) = args.first()
            && let Some(role) = v.try_as_str()
        {
            let has = role.is_some_and(|r| self.principal.roles.contains(r));
            return Ok(ExprSimplifyResult::Simplified(lit(has)));
        }
        Ok(ExprSimplifyResult::Original(args))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if self.kind != IdentityFn::HasRole {
            return Ok(ColumnarValue::Scalar(self.value()));
        }
        let roles = args.args[0].to_array(args.number_rows)?;
        let roles = arrow::compute::cast(&roles, &DataType::Utf8)?;
        let roles = roles
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("cast to Utf8");
        let out: BooleanArray = roles
            .iter()
            .map(|r| r.map(|r| self.principal.roles.contains(r)))
            .collect();
        Ok(ColumnarValue::Array(Arc::new(out)))
    }
}

// The "gateway": one shared catalog, one session per request

struct Gateway {
    base: SessionContext,
    auth: TokenAuthenticator,
    policies: PolicyCatalog,
}

impl Gateway {
    async fn session_for(&self, principal: Principal) -> Result<SessionContext> {
        let principal = Arc::new(principal);

        // Start from the shared state (same catalog, same tables) and bind the
        // identity functions to this principal.
        let mut state = self.base.state();
        for kind in [IdentityFn::UserId, IdentityFn::OrgId, IdentityFn::HasRole] {
            state.register_udf(Arc::new(IdentityUdf::udf(kind, Arc::clone(&principal))))?;
        }

        // Resolve every table policy for this principal up front. A policy
        // that doesn't parse or type-check fails the session, not the query.
        let mut compiled = HashMap::new();
        for (table, policy) in &self.policies {
            let arrow_schema = self.base.table_provider(*table).await?.schema();
            let schema = DFSchema::try_from(arrow_schema.as_ref().clone())?;
            let parse = |sql: &str| state.create_logical_expr(sql, &schema);
            compiled.insert(
                table.to_string(),
                compile_policy(table, policy, &principal, &schema, &parse)?,
            );
        }

        // Our rule runs first so type coercion and every optimizer rule see
        // the rewritten plan.
        let rls = Arc::new(RowLevelSecurity { policies: compiled });
        let mut rules: Vec<Arc<dyn AnalyzerRule + Send + Sync>> = vec![rls];
        rules.extend(state.analyzer().rules.iter().cloned());
        let state = SessionStateBuilder::new_from_existing(state)
            .with_analyzer_rules(rules)
            .build();

        Ok(SessionContext::new_with_state(state))
    }

    /// One request: `Authorization: Bearer <token>` plus a SQL string.
    async fn handle(&self, bearer: &str, sql: &str) -> Result<Vec<RecordBatch>> {
        let principal = self.auth.authenticate(bearer)?;
        let ctx = self.session_for(principal).await?;

        // Read-only, and no SET: otherwise a caller could change session
        // config, create tables over arbitrary files, or write data.
        let options = SQLOptions::new()
            .with_allow_ddl(false)
            .with_allow_dml(false)
            .with_allow_statements(false);
        ctx.sql_with_options(sql, options).await?.collect().await
    }
}

fn customers() -> RecordBatch {
    RecordBatch::try_from_iter(vec![
        ("id", Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5])) as ArrayRef),
        (
            "name",
            Arc::new(StringArray::from(vec!["Amina", "Brian", "Cissy", "Dan", "Esther"])),
        ),
        (
            "org_id",
            Arc::new(StringArray::from(vec!["east", "west", "east", "west", "east"])),
        ),
        (
            "phone",
            Arc::new(StringArray::from(vec![
                "0772111234", "0701222345", "0753333456", "0784444567", "0705555678",
            ])),
        ),
        (
            "ssn",
            Arc::new(StringArray::from(vec![
                "111-11-1111", "222-22-2222", "333-33-3333", "444-44-4444", "555-55-5555",
            ])),
        ),
        (
            "deleted",
            Arc::new(BooleanArray::from(vec![false, false, true, false, false])),
        ),
    ])
    .unwrap()
}

fn orders() -> RecordBatch {
    RecordBatch::try_from_iter(vec![
        ("id", Arc::new(Int32Array::from(vec![10, 11, 12, 13, 14])) as ArrayRef),
        ("customer_id", Arc::new(Int32Array::from(vec![1, 2, 3, 5, 4]))),
        ("amount", Arc::new(Int64Array::from(vec![100, 250, 75, 300, 60]))),
    ])
    .unwrap()
}

