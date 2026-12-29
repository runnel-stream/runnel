# dbt-shop

A small dbt project for PostgreSQL, for trying the recipe
[`dbt-then-slack`](../../recipes/dbt-then-slack/) and the `dbt` rill without
a project of your own.

- `seeds/raw_orders.csv`: six orders.
- `models/stg_orders.sql`: a view of the orders with their day.
- `models/daily_revenue.sql`: a table of paid orders and revenue per day.
- `models/schema.yml`: six tests.

Everything has the tag `daily`. `dbt build` loads the seed, builds the two
models and runs the tests: nine results.

In a node of the `dbt` rill:

```yaml
project:
  git: {url: "https://github.com/runnel-stream/runnel.git", ref: main, subdir: examples/dbt-shop}
```
