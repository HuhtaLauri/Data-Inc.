{% macro datainc_create_raw_views() %}
  {#
    Create raw views pointing at partitioned CSV files.

    dbt `source()` references expect relations (tables/views) to exist in the
    warehouse. Since our "raw" layer lives as files on disk, we create a small
    set of views in the `raw` schema at run start.

    Raw root layout:
      data/raw/<env>/<source>/<table>/dt=YYYY-MM-DD/*.csv
  #}

  {% set raw_root = env_var('DATAINC_RAW_ROOT', 'data/raw') %}
  {% set env_name = target.name %}

  {% set plans_path = raw_root ~ '/' ~ env_name ~ '/catalog/plans/plans.csv' %}
  {% set accounts_glob = raw_root ~ '/' ~ env_name ~ '/app/accounts/dt=*/accounts.csv' %}
  {% set users_glob = raw_root ~ '/' ~ env_name ~ '/app/users/dt=*/users.csv' %}
  {% set subs_glob = raw_root ~ '/' ~ env_name ~ '/billing/subscriptions/dt=*/subscriptions.csv' %}
  {% set usage_glob = raw_root ~ '/' ~ env_name ~ '/product/usage_events/dt=*/usage_events.csv' %}

  {% do run_query('create schema if not exists raw') %}

  {% do run_query("""
    create or replace view raw.plans as
    select *
    from read_csv_auto('""" ~ plans_path ~ """', header=true, union_by_name=true)
  """) %}

  {% do run_query("""
    create or replace view raw.accounts as
    select *
    from read_csv_auto(
      '""" ~ accounts_glob ~ """',
      header=true,
      union_by_name=true,
      hive_partitioning=true
    )
  """) %}

  {% do run_query("""
    create or replace view raw.users as
    select *
    from read_csv_auto(
      '""" ~ users_glob ~ """',
      header=true,
      union_by_name=true,
      hive_partitioning=true
    )
  """) %}

  {% do run_query("""
    create or replace view raw.subscriptions as
    select *
    from read_csv_auto(
      '""" ~ subs_glob ~ """',
      header=true,
      union_by_name=true,
      hive_partitioning=true
    )
  """) %}

  {% do run_query("""
    create or replace view raw.usage_events as
    select *
    from read_csv_auto(
      '""" ~ usage_glob ~ """',
      header=true,
      union_by_name=true,
      hive_partitioning=true
    )
  """) %}

  {{ return('') }}
{% endmacro %}
