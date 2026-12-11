import re
from dataclasses import dataclass, replace
from types import SimpleNamespace
from typing import Optional

import pytest

from dbt.adapters.athena.impl import AthenaAdapter

from .utils import macro_caller

MACROS = "materializations/models/"


@dataclass(frozen=True)
class _Relation:
    identifier: str
    schema: str = "ns"
    database: str = "s3tablescatalog/bucket"
    type: Optional[str] = None

    def __str__(self):
        return self.identifier

    def incorporate(self, path=None, type=None):
        identifier = (path or {}).get("identifier", self.identifier)
        return replace(self, identifier=identifier, type=type or self.type)

    @property
    def is_view(self):
        return self.type == "view"


class _Config(dict):
    def get(self, key, default=None):
        return super().get(key, default)


class _Catalog:
    def __init__(self, tables, too_many_partitions=False, failing_sql=None, failing_renames=()):
        self.tables = {name: [rows] for name, rows in tables.items()}
        self.too_many_partitions = too_many_partitions
        self.failing_sql = failing_sql
        self.failing_renames = set(failing_renames)
        self.ctas_relations = []
        self.ops = []

    def run(self, sql):
        sql = " ".join(str(sql).split())
        self.ops.append(sql)
        if sql == self.failing_sql:
            raise RuntimeError("query failed")

        insert = re.fullmatch(r'insert into (\S+) \("id"\) select "id" from (\S+) where (.*)', sql)
        if insert:
            name, source, batch = insert.groups()
            self.tables[name] += [f"{row} where {batch}" for row in self.tables[source]]
            return "OK"

        name, body = re.fullmatch(r"create table (\S+) as (.*)", sql).groups()
        if name in self.tables:
            raise RuntimeError(f"TABLE_ALREADY_EXISTS: {name}")
        source = re.fullmatch(r'select "id" from (\S+?)(?: where (.*))?', body)
        if source is None:
            self.tables[name] = [body]
        else:
            rows, batch = self.tables[source.group(1)], source.group(2)
            self.tables[name] = [f"{row} where {batch}" if batch else row for row in rows]
        return "OK"

    def run_catching(self, sql, relation=None):
        self.ctas_relations.append(str(relation))
        if self.too_many_partitions:
            self.too_many_partitions = False
            self.ops.append(str(sql))
            self.tables[str(sql).split()[2]] = ["partly written"]
            return "TOO_MANY_OPEN_PARTITIONS"
        return self.run(sql)

    def statement(self, name, language="sql", caller=None):
        self.ops.append(f"statement {name}: " + " ".join(str(caller()).split()))

    def get_relation(self, database=None, schema=None, identifier=None):
        return _Relation(identifier, type="table") if identifier in self.tables else None

    def load_relation(self, relation):
        return self.get_relation(identifier=relation.identifier)

    def drop(self, relation):
        self.ops.append(f"drop {relation}")
        self.tables.pop(str(relation), None)

    def rename(self, old, new):
        self.ops.append(f"rename {old} {new}")
        if (str(old), str(new)) in self.failing_renames:
            raise RuntimeError(f"ConflictException: {old} to {new}")
        if str(old) not in self.tables or str(new) in self.tables:
            raise RuntimeError(f"cannot rename {old} to {new}")
        self.tables[str(new)] = self.tables.pop(str(old))


def _materialize(catalog, materialization, config=None, full_refresh=False):
    adapter = SimpleNamespace(
        dispatch=lambda name, package: (
            lambda temporary, relation, code, language, skip: f"create table {relation} as {code}"
        ),
        run_query_with_partitions_limit_catching=catalog.run_catching,
        is_s3_tables_database=lambda database: True,
        get_columns_in_relation=lambda relation: [SimpleNamespace(quoted='"id"')],
        get_relation=catalog.get_relation,
        rename_s3_tables_relation=catalog.rename,
        apply_s3_tables_table_config=lambda relation, table_config: None,
        commit=lambda: None,
    )
    adapter.swap_s3_tables_relation = lambda *relations: AthenaAdapter.swap_s3_tables_relation(
        adapter, *relations
    )

    files = {
        "create_table_as": "table/create_table_as.sql",
        "s3_tables_rebuild": "table/s3_tables_rebuild.sql",
        "table": "table/table.sql",
        "incremental": "incremental/incremental.sql",
    }
    callers = {}

    def macro(file, name):
        return lambda *args, **kwargs: callers[file](name, *args, **kwargs)

    context = dict(
        adapter=adapter,
        api=SimpleNamespace(
            Relation=SimpleNamespace(
                create=lambda identifier, type=None, **kw: _Relation(identifier, type=type)
            )
        ),
        config=_Config({"incremental_strategy": "append", **(config or {})}),
        model={"alias": "t", "language": "sql"},
        this=_Relation("t"),
        database="s3tablescatalog/bucket",
        schema="ns",
        compiled_code="select 1 as id",
        flags=SimpleNamespace(FULL_REFRESH=full_refresh),
        should_full_refresh=lambda: full_refresh,
        target=SimpleNamespace(s3_data_dir="s3://data/", s3_data_naming="table_unique"),
        pre_hooks=[],
        post_hooks=[],
        run_hooks=lambda hooks, inside_transaction=True: "",
        resolve_table_type=lambda: "iceberg",
        validate_get_incremental_strategy=lambda strategy, table_type: strategy,
        incremental_validate_on_schema_change=lambda value, default: default,
        incremental_insert=lambda on_schema_change, tmp, target, existing, force_batch: (
            f'insert into {target} select "id" from {tmp}'
        ),
        get_partition_batches=lambda sql, as_subquery: ["p = 1", "p = 2"],
        run_query=catalog.run,
        statement=catalog.statement,
        drop_relation=catalog.drop,
        load_relation=catalog.load_relation,
        make_temp_relation=lambda relation, suffix="__dbt_tmp", temp_schema=None: (
            relation.incorporate(path={"identifier": relation.identifier + suffix})
        ),
        persist_docs=lambda relation, model: None,
        log=lambda message: None,
        safe_create_table_as=macro("create_table_as", "safe_create_table_as"),
        s3_tables_recover=macro("s3_tables_rebuild", "s3_tables_recover"),
        s3_tables_rebuild=macro("s3_tables_rebuild", "s3_tables_rebuild"),
    )
    for name, path in files.items():
        callers[name] = macro_caller(MACROS + path, **context)

    return callers[materialization](f"dbt_macro__materialization_{materialization}_athena")


SWAP = ["rename t t__bkp", "rename t__ha t", "drop t__bkp"]
LEFTOVER_DROPS = ["drop t__ha", "drop t__ha__tmp_not_partitioned"]


def test_table_model_swaps_a_new_table_in_by_name():
    catalog = _Catalog({"t": "select 0 as id", "t__ha": "left by a killed run"})

    _materialize(catalog, "table")

    assert catalog.tables == {"t": ["select 1 as id"]}
    assert catalog.ops == [
        *LEFTOVER_DROPS,
        "create table t__ha as select 1 as id",
        *SWAP,
        "statement main: SELECT 'OK';",
    ]
    assert catalog.ctas_relations == ["t__ha"]
    assert not any("merge into" in op for op in catalog.ops)


@pytest.mark.parametrize(
    "too_many_partitions,force_batch,first_ops",
    [
        (True, False, ["create table t__ha as select 1 as id", "drop t__ha"]),
        (False, True, []),
    ],
    ids=["over-100-partitions", "force-batch"],
)
def test_table_model_batches_into_the_staging_table(too_many_partitions, force_batch, first_ops):
    catalog = _Catalog({"t": "select 0 as id"}, too_many_partitions=too_many_partitions)

    _materialize(catalog, "table", config={"partitioned_by": ["p"], "force_batch": force_batch})

    assert catalog.tables == {"t": ["select 1 as id where p = 1", "select 1 as id where p = 2"]}
    assert catalog.ops == [
        *LEFTOVER_DROPS,
        *first_ops,
        "drop t__ha__tmp_not_partitioned",
        "create table t__ha__tmp_not_partitioned as select 1 as id",
        'create table t__ha as select "id" from t__ha__tmp_not_partitioned where p = 1',
        'insert into t__ha ("id") select "id" from t__ha__tmp_not_partitioned where p = 2',
        "drop t__ha__tmp_not_partitioned",
        *SWAP,
        "statement main: SELECT 't__ha with many partitions created';",
    ]


def test_failed_build_leaves_the_old_table():
    catalog = _Catalog({"t": "select 0 as id"}, failing_sql="create table t__ha as select 1 as id")

    with pytest.raises(RuntimeError, match="query failed"):
        _materialize(catalog, "table")

    assert catalog.tables == {"t": ["select 0 as id"]}
    assert not any(op.startswith("rename") for op in catalog.ops)


def test_failed_second_rename_puts_the_old_table_back_and_the_next_run_swaps():
    catalog = _Catalog({"t": "select 0 as id"}, failing_renames=[("t__ha", "t")])

    with pytest.raises(RuntimeError, match="^ConflictException: t__ha to t$"):
        _materialize(catalog, "table")

    assert catalog.tables == {"t": ["select 0 as id"], "t__ha": ["select 1 as id"]}
    assert catalog.ops[-3:] == ["rename t t__bkp", "rename t__ha t", "rename t__bkp t"]

    catalog.failing_renames = set()
    catalog.ops = []
    _materialize(catalog, "table")

    assert catalog.tables == {"t": ["select 1 as id"]}
    assert catalog.ops[:3] == [*LEFTOVER_DROPS, "create table t__ha as select 1 as id"]


def test_failed_first_rename_raises_its_own_error_and_changes_nothing():
    catalog = _Catalog({"t": "select 0 as id"}, failing_renames=[("t", "t__bkp")])

    with pytest.raises(RuntimeError, match="^ConflictException: t to t__bkp$"):
        _materialize(catalog, "table")

    assert catalog.tables == {"t": ["select 0 as id"], "t__ha": ["select 1 as id"]}
    assert [op for op in catalog.ops if op.startswith("rename")] == ["rename t t__bkp"]


def test_failed_rollback_logs_its_error_and_raises_the_rename_error(dbt_debug_caplog):
    catalog = _Catalog({"t": "select 0 as id"}, failing_renames=[("t__ha", "t"), ("t__bkp", "t")])

    with pytest.raises(RuntimeError, match="^ConflictException: t__ha to t$"):
        _materialize(catalog, "table")

    assert catalog.tables == {"t__bkp": ["select 0 as id"], "t__ha": ["select 1 as id"]}
    assert "Could not rename t__bkp back to t: ConflictException: t__bkp to t" in (
        dbt_debug_caplog.getvalue()
    )

    catalog.failing_renames = set()
    catalog.ops = []
    _materialize(catalog, "table")

    assert catalog.tables == {"t": ["select 1 as id"]}
    assert catalog.ops[0] == "rename t__bkp t"


@pytest.mark.parametrize(
    "materialization,statement",
    [("table", "SELECT 'OK';"), ("incremental", "select 'OK'")],
)
def test_first_build_gets_no_rerun_that_drops_an_existing_table(materialization, statement):
    catalog = _Catalog({})

    _materialize(catalog, materialization)

    assert catalog.tables == {"t": ["select 1 as id"]}
    assert catalog.ops == [
        *LEFTOVER_DROPS,
        "create table t as select 1 as id",
        f"statement main: {statement}",
    ]
    assert catalog.ctas_relations == ["None"]


def test_table_model_puts_a_leftover_backup_back_before_it_builds():
    catalog = _Catalog({"t__bkp": "select 0 as id", "t__ha": "partly written"})

    _materialize(catalog, "table")

    assert catalog.tables == {"t": ["select 1 as id"]}
    assert catalog.ops == [
        "rename t__bkp t",
        *LEFTOVER_DROPS,
        "create table t__ha as select 1 as id",
        *SWAP,
        "statement main: SELECT 'OK';",
    ]


def test_incremental_full_refresh_swaps_a_new_table_in_by_name():
    catalog = _Catalog({"t": "select 0 as id"})

    _materialize(catalog, "incremental", full_refresh=True)

    assert catalog.tables == {"t": ["select 1 as id"]}
    assert catalog.ops == [
        *LEFTOVER_DROPS,
        "drop t__dbt_tmp",
        "create table t__ha as select 1 as id",
        *SWAP,
        "statement main: select 'OK'",
    ]


@pytest.mark.parametrize(
    "leftovers,recovery",
    [
        ({"t__bkp": "select 0 as id", "t__ha": "partly written"}, ["rename t__bkp t"]),
        (
            {"t": "select 0 as id", "t__bkp": "older", "t__ha__tmp_not_partitioned": "x"},
            ["drop t__bkp"],
        ),
    ],
    ids=["model-table-missing", "model-table-present"],
)
def test_incremental_run_recovers_and_cleans_leftovers(leftovers, recovery):
    catalog = _Catalog(leftovers)

    _materialize(catalog, "incremental")

    assert catalog.tables == {"t": ["select 0 as id"]}
    assert catalog.ops == [
        *recovery,
        *LEFTOVER_DROPS,
        "create table t__dbt_tmp as select 1 as id",
        'statement main: insert into t select "id" from t__dbt_tmp',
        "drop t__dbt_tmp",
    ]
