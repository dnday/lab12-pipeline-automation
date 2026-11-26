# Lab 12 — Data Pipeline Automation: Report

Environment: **GitHub Codespaces** (Option 1), Python 3.12 · Airflow 3.4.0 · dbt 1.12.7 + dbt-duckdb 1.11.1 · DuckDB 2.0.

## Part A — Environment

Repo created from the template, codespace created on `main`, `setup.sh` finished with `Setup complete`.
Small change: added the `sshd` dev-container feature so the codespace can also be driven from a local terminal (`gh codespace ssh`).

## Part B — Pipeline by hand

`make el` → 3 raw tables (customers 20, products 10, sales 244) · `make transform` → 8 models OK · `make test` → **PASS=17 WARN=1 ERROR=0**.

**B1 — pandas vs SQL in `stg_sales.sql`**

| pandas (Practice 10) | dbt SQL |
|---|---|
| `pd.to_datetime(errors="coerce")` | `try_cast(trim(order_date) as date)` — bad date → NULL instead of crash |
| `pd.to_numeric(...).fillna(0)` | `coalesce(try_cast(trim(quantity) as integer), 0)` |
| `drop_duplicates("order_id")` | `qualify row_number() over (partition by order_id order by _source_file desc) = 1` |
| drop negative quantity | `where quantity >= 0` |

**B2 — 244 → 241 rows**

| Step | Rows | Removed row |
|---|---|---|
| `raw.sales` | 244 | — |
| dedupe (`qualify row_number`) | 243 | order **1011** appears twice |
| `where quantity >= 0` → `staging.stg_sales` | **242** | order **1241**, quantity `-1` |
| `where order_date is not null` → `dw.fact_sales` | **241** | order **1242**, date `not-a-date` |

Proof: `SELECT count(*) FROM raw.sales` = 244, `count(DISTINCT order_id)` = 243, `staging.stg_sales` = 242, `dw.fact_sales` = 241.

**B3 — the warning** is `not_null_stg_sales_order_date` (1 row: order 1242). It is configured with
`severity: warn` in `staging/schema.yml`. The bad date is a *known, handled* problem — the row is kept in staging
for auditing and filtered out before `fact_sales` — so it should be reported but must not stop the pipeline.

**B4 — build order.** dbt reads `{{ ref('stg_sales') }}` in `fact_sales.sql` and builds a dependency graph (DAG)
from all `ref()` / `source()` calls. Models are run in topological order, so `stg_sales` is always built first.
You never write the order by hand.

## Part C — Airflow

DAG `retail_pipeline` unpaused and triggered: all 5 tasks **success**.

- **report log**: monthly revenue per category, 2024-01 … 2024-06 (e.g. 2024-02 Electronics 163,600,000).
- **XCom**: `check_source_files` → `['customers.csv', 'products.csv', 'sales_2024_h1.csv']`;
  `extract_load` → `{'customers': 20, 'products': 10, 'sales': 244}`.
- **In `dags/retail_pipeline.py`**: schedule `"@daily"` (cron `0 0 * * *`, `catchup=False`);
  retries `default_args = {"retries": 1, "retry_delay": 20s}` and `retries=0` on `dbt_test`;
  order `loaded >> dbt_run >> dbt_test >> report()`.

## Part D — Automation in action

**Scenario 1 (new day).** `make new-day` + trigger → success, `raw.sales` 244 → 289, report now contains **2024-07**
(Electronics 54,150,000 · Furniture 16,400,000 · Accessories 10,750,000). No code changed.

**Scenario 2 (bad data).** `make break` + trigger → run **failed**:

- Red task: **`dbt_test`** — `relationships_fact_sales_customer_id__customer_id__ref_dim_customer_ … FAIL 1`
  (order 1289, `customer_id = 999` not in `dim_customer`).
- Not run: **`report`** → `upstream_failed`. Good: nobody receives a revenue report built on broken data.
- `make fix` + trigger → all green again.

**Discussion.** Yes — when `dbt_test` failed, `dbt_run` had **already** written the bad row:
`SELECT * FROM dw.fact_sales WHERE customer_id = 999` returned order 1289. `run` then `test` = "load first, check later".

`dbt build` runs each model's tests right after the model and **skips the children** of a model whose test fails.
Tried it: `fact_sales` was still created (tests run *after* a model is built), and in this run
`mart_monthly_revenue` was *not* skipped — the `relationships` test has two parents (`fact_sales` and `dim_customer`).
To really stop bad data *before* the warehouse: test it earlier — a `relationships` test on
`stg_sales.customer_id → stg_customers` (staging is a view, so nothing is materialised), or validate in
`check_source_files`, and use `dbt build` so a failure blocks the `dw` models downstream.

## Part E — Exercises

| # | Deliverable | Result |
|---|---|---|
| 1 | `mart_sales_region_month.sql` | revenue per `ym` × `region` (join `dim_customer`, `dim_date`) |
| 2 | `mart_top5_products_per_category.sql` | `row_number() over (partition by category …)` + `qualify <= 5` |
| 3 | `mart_revenue_growth.sql` | `lag(revenue) over (order by ym)` → e.g. 2024-02 +130.03 %, 2024-07 −37.73 % |
| 4 | `mart_top_customers.sql` | top 10 by spend — #1 Nanda Pratama (Papua) 65,900,000 |
| 5 | new test | `accepted_values` on `dim_product.category` ∈ {Electronics, Furniture, Accessories} — PASS |
| 6 | new DAG task | `export_monthly_revenue` after `report` → `data/export/monthly_revenue.csv` |

Final: `make transform test` → 12 models OK, **PASS=18 WARN=1 ERROR=0** (19 tests); DAG with 6 tasks all success.

Bug hit on the way: DuckDB raised `Binder Error: Combining QUALIFY with GROUP BY ALL is not supported yet`
→ replaced `group by all` with an explicit `group by p.category, p.product_name`. dbt marked the model `ERROR`
and Airflow stopped at `dbt_run` with every later task `upstream_failed` — the same protection as Scenario 2.

## Lessons learned

1. **Split the script into tasks.** When something breaks, Airflow shows *which* step is red and its log — no
   need to read the whole `etl.py`.
2. **ELT: load raw first, clean in SQL.** `raw.*` keeps the source exactly as it arrived (`all_varchar`, `_source_file`),
   so every dropped row can be traced back (B2).
3. **`try_cast` + tests > crashing.** Bad values become NULL and a test reports them; `severity: warn` vs `error`
   is a business decision about what may stop the pipeline.
4. **`ref()` is the dependency graph.** dbt works out the build order; adding a new mart is just a new `.sql` file.
5. **Tests are only a gate if they run before the data is used.** `dbt run` → `dbt test` lets bad rows reach `dw`;
   the test still protected the *report*, but stopping it in the warehouse needs earlier tests / `dbt build`.
6. **Automation = no code change for new data.** The `sales_*.csv` glob plus a daily schedule picked up July by itself.
7. **Retries are for flaky things, not for bad data** — that is why `dbt_test` has `retries=0`.
8. **Reproducible environment.** The dev container gives everyone the same Python/Airflow/dbt versions; the only
   change needed was one line (`sshd` feature) in `devcontainer.json`.
