# genlakehouse
A repo to store a metadata-driven medallion architecture loading pattern for Microsoft Fabric Lakehouse

# Contoso Retail Group – Fabric Data Warehouse (Raw → Cleansed → Modelled)

Warehouse-only solution. The lakehouse (from `Retail_Source_Data_Generator.ipynb`) is just the *landing zone*; every layer you model and query lives in one Fabric Warehouse, separated by schema.

```
Lakehouse (10 source schemas)         Warehouse
 ref pim crm pos ecom scm wms hr mktg ─▶ raw (52 tables, 1:1 copy)
                                          └▶ cleansed (52 tables: typed, standardised, de-duplicated, filtered)
                                              └▶ modelled (27 dimensions + 9 facts, star schema)
                                         etl   (config, run log, load procedures, orchestration)
```

## 1. Files and run order

| Order | File | What it does |
|---|---|---|
| 1 | `00_schemas_and_etl_framework.sql` | Schemas, `etl.settings`, `etl.load_config` (**one row per object, drives the pipeline**), `etl.run_log`, `etl.usp_log` |
| 2 | `01_raw_tables.sql` | 52 raw tables, column-for-column copies of the lakehouse tables (+ `_load_ts`) |
| 3 | `02_cleansed_tables.sql` | 52 cleansed tables |
| 4 | `03_modelled_tables.sql` | 27 dimensions, 9 facts (drops facts first, so it is re-runnable) |
| 5 | `04_modelled_constraints.sql` | Informational PK/FK (`NOT ENFORCED`) so Power BI / lineage see the relationships |
| 6 | `10_proc_load_raw.sql` | Generic raw loader (dynamic SQL, reads the lakehouse via three-part name) |
| 7 | `11_procs_load_cleansed.sql` | `cleansed.usp_load_<table>` × 52 |
| 8 | `12_procs_load_modelled.sql` | `modelled.usp_load_<table>` × 36 |
| 9 | `13_procs_orchestration.sql` | `etl.usp_run_raw / _cleansed / _modelled / _all`, `etl.usp_run_object` (pipeline entry point), `etl.usp_reconcile` |
| – | `20_validation_queries.sql` | Run log, reconciliation, unknown-member rates, SCD2 checks, a sample business query |

**Setup**
1. Create a Warehouse **in the same workspace** as the lakehouse. Run `00` … `13` in order (the editor treats `GO` as a new batch).
2. Edit the `lakehouse_name` row in `etl.settings` if your lakehouse is not called `lh_retail_source`.
3. Make sure the lakehouse SQL analytics endpoint has synced the generated tables (see Troubleshooting).
4. Smoke test without a pipeline: `EXEC etl.usp_run_all;` – sequential, end to end. Then `20_validation_queries.sql`.

## 2. What each layer does

**Raw** – exact copy, nothing fixed. Load mode per table in `etl.load_config.load_mode`: `FULL` (truncate + insert) or `APPEND_BATCH` (only rows whose `_batch_id` is newer than what is already in raw). Raw is the audit trail.

**Cleansed** – one table per business entity, each rebuilt from raw by a single `INSERT … SELECT`. Where each source problem is fixed:

| Problem injected by the generator | Fixed in | How |
|---|---|---|
| Exact duplicate rows (all large tables) | every cleansed table | `ROW_NUMBER()` per business key, newest `_extract_ts` / `modified_ts` wins |
| Duplicate *people* in `crm.customers` | `cleansed.customer` | `master_customer_id` = lowest id sharing the same e-mail |
| Same shopper in CRM, loyalty and web | `cleansed.customer_xref` | every source id → one `customer_bk` (golden CRM id, or 10¹⁰ + web id for web-only shoppers) |
| `dd/MM/yyyy HH:mm:ss`, ISO, `yyyyMMdd`, 3 `dob` formats | all typed tables | parsed to `date` / `datetime2` |
| Casing / padding (`' red'`, `'RED'`), lower-case SKUs | all | `LTRIM/RTRIM`, `UPPER`/`LOWER`, init-cap |
| `Y/N/1/0/true/false`, `M/Male/female/X/NULL` | customer, product, store… | mapped to `bit` / `M F X U` |
| `VOID`, `TRAINING`, `NO_SALE` transactions; `VOIDED` lines; soft-deleted customers | `pos_transaction`, `pos_transaction_line`, `customer` | filtered out |
| Different payment / return-reason codes per system | `payment_method_xref`, `return_reason_xref` (normalised) | mapped to master ids in the fact loads |
| Loyalty card text on POS sales | `pos_transaction.loyalty_member_id` | parsed from `LC0000012345` |

**Modelled** – dimensions first (tiers 10 → 20 → 30), then facts (tier 40). Every dimension has an `Unknown` member with key `-1`, so fact joins never drop rows. SCD2 dimensions (`dim_product` on price, `dim_customer` on address, `dim_employee` on store/role) rebuild contiguous, non-overlapping version ranges from the source validity dates (`LEAD`), and facts pick the version in force on the transaction date. Everything else is SCD1.

## 3. Metadata-driven pipeline (build in the Fabric portal)

`etl.load_config` lists every object; the pipeline just walks it. Two pipelines are needed because a ForEach cannot contain another ForEach.

**Child: `pl_load_layer_group`** – parameters `layer` (string), `run_order` (int), `run_id` (string)
1. *Lookup* `Get objects` (Warehouse, first row only **off**):
   `SELECT object_name FROM etl.load_config WHERE enabled = 1 AND layer = '@{pipeline().parameters.layer}' AND run_order = @{pipeline().parameters.run_order}`
2. *ForEach* over `@activity('Get objects').output.value`, sequential **off**, batch count 8 (tune to capacity). Inside it, one *Stored procedure* activity: `etl.usp_run_object` with `layer = @pipeline().parameters.layer`, `object_name = @item().object_name`, `run_id = @pipeline().parameters.run_id`.

**Parent: `pl_retail_dw_load`**
1. *(optional)* *Notebook* activity running `Retail_Source_Data_Generator` to refresh the lakehouse.
2. *Lookup* `Get groups`: `SELECT layer, run_order FROM etl.v_load_groups ORDER BY layer_seq, run_order` (raw 10 → cleansed 10, 20 → modelled 10, 20, 30, 40).
3. *ForEach* over the groups, **sequential** (batch count 1) → *Invoke pipeline* `pl_load_layer_group` (wait for completion) with `layer = @item().layer`, `run_order = @item().run_order`, `run_id = @pipeline().RunId`.
4. *Script* activity: `SELECT COUNT(*) FROM etl.run_log WHERE run_id = '@{pipeline().RunId}' AND status = 'FAILED'` and fail the pipeline if > 0.

Then add a schedule or a trigger on the generator finishing. Disable a table by setting `enabled = 0` in `etl.load_config`; add a new one by inserting a row and creating its procedure.

Why T-SQL cross-database loads instead of a Copy activity for raw: the data never leaves OneLake, the Warehouse engine does the work in parallel, and the loader is one generic procedure. If you want to demonstrate Copy activities, swap the raw ForEach body for a Copy (source = lakehouse table, sink = `raw.<object>`, pre-copy `TRUNCATE`) and keep everything downstream unchanged.

## 4. Design decisions you may want to revisit

* **Full rebuild every run** – simple, correct, and fine for a 10 GB sample. Incremental loading is the obvious next step (the `APPEND_BATCH` raw mode and `_batch_id` are already there).
* **Surrogate keys are `ROW_NUMBER()` values regenerated each run.** Facts are rebuilt in the same run, so the model is always consistent, but keys are not stable across runs. I avoided `IDENTITY` and `MERGE` because the Fabric documentation I found is inconsistent about their status; revisit once you confirm support in your tenant.
* **Facts use the customer's *current* segment and loyalty tier** (not as-at transaction date) to keep the 140M-row sales load tractable.
* **POS lines have no order status** (→ Unknown); **web orders have no cashier** (→ Unknown); `fact_web_session` has no channel because sessions carry none.
* **Margins are in USD**: sales amounts are converted to USD with the daily rate in `cleansed.fx_rate`, and margin uses the product's base cost.
* No Warehouse-level security, row-level security or semantic model yet.

## 5. What was and wasn't verified

* The generator notebook ran end to end locally (Spark, 1 % and 10 % scale) – not in Fabric.
* **All 52 cleansed loads, 27 dimension loads and 9 fact loads were executed** by translating the exact `SELECT` statements to DuckDB and running them against the generated sample data: 0 errors; fact rows equal their valid source rows (no join fan-out); SCD2 versions do not overlap; unknown-member rates match what the generator injects.
* **Not run on a real Fabric Warehouse.** The procedures, `etl.*` objects, constraints and the cross-database raw loader were only parse-checked. Expect to fix small dialect issues on first run. The likeliest suspects: dynamic SQL in `etl.usp_load_raw_table`, `THROW`, `CREATE OR ALTER PROCEDURE` inside the editor, and `TRUNCATE` inside procedures.
* **Not measured:** run time and capacity at 10 GB. `fact_sales_line` (~140M POS lines with ~20 joins) is the heaviest statement; start with `SCALE_FACTOR = 0.1` in the generator and scale up.

## 6. Troubleshooting

* *Invalid object name `lh_retail_source.pos.transaction_line`* – the lakehouse SQL endpoint has not picked up the tables yet (or the lakehouse is not schema-enabled). Refresh the endpoint metadata and retry; confirm the name in `etl.settings`.
* *Raw load fails on a type* – the lakehouse endpoint exposes Delta `string` as `varchar(8000)`; raw uses `varchar(255)`. If you changed the generator to produce longer text, widen the column in `01_raw_tables.sql`.
* *A run fails half way* – tables load with truncate + insert (no wrapping transaction), so a failed table is left empty/partial. Fix the cause and re-run that object: `EXEC etl.usp_run_object 'cleansed', 'customer';`.
* *Everything looks empty in a fact* – check `etl.run_log` for the upstream cleansed table, then `EXEC etl.usp_reconcile;`.
