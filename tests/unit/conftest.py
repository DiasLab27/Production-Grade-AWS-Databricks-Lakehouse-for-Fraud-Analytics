"""Shared pytest fixtures for unit tests."""
import os
import sys
from pathlib import Path
from types import ModuleType, SimpleNamespace

import pytest
from pyspark.sql import SparkSession

SRC = Path(__file__).parents[2] / "databricks" / "src"

# Spark workers must use the same Python as the tests.
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)


@pytest.fixture(scope="session")
def spark():
    return (
        SparkSession.builder.master("local[2]")
        .appName("lakehouse-unit-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


class FakeDlt(ModuleType):
    """Minimal stand-in for the `dlt` module: records definitions, serves input tables."""

    def __init__(self, tables):
        super().__init__("dlt")
        self.tables = tables
        self.functions = {}
        self.expectations = {}
        self.flows = []
        self.properties = {}

    def table(self, name, **options):
        self.properties[name] = options.get("table_properties", {})

        def register(func):
            self.functions[name] = func
            self.expectations[name] = getattr(func, "_expectations", {})
            return func

        return register

    view = table

    def expect_all(self, rules, action="warn"):
        def mark(func):
            func._expectations = {
                **getattr(func, "_expectations", {}),
                **{name: (rule, action) for name, rule in rules.items()},
            }
            return func

        return mark

    def expect_all_or_drop(self, rules):
        return self.expect_all(rules, "drop")

    def expect(self, name, rule):
        return self.expect_all({name: rule})

    def expect_or_drop(self, name, rule):
        return self.expect_all({name: rule}, "drop")

    def create_streaming_table(self, name, table_properties, **_):
        self.properties[name] = table_properties

    def apply_changes(self, **options):
        self.flows.append(options)

    def read(self, name):
        return self.tables[name]

    read_stream = read

    def run(self, name):
        """Build a dataset and drop the rows that its blocking expectations reject."""
        df = self.functions[name]()
        for rule, action in self.expectations[name].values():
            if action == "drop":
                df = df.where(rule)
        return df


class FakeReader:
    """Stand-in for spark.readStream: serves input tables and records the options per table."""

    def __init__(self, tables, reads, options=None):
        self.tables, self.reads, self.options = tables, reads, options or {}

    def option(self, key, value):
        return FakeReader(self.tables, self.reads, {**self.options, key: value})

    def table(self, name):
        name = name.split(".")[-1]
        self.reads[name] = self.options
        return self.tables[name]


@pytest.fixture
def load_pipeline(spark, monkeypatch):
    """Execute the real pipeline source file against in-memory tables."""

    def load(relative_path, tables=None, conf=None):
        fake = FakeDlt(tables or {})
        monkeypatch.setitem(sys.modules, "dlt", fake)
        settings = conf or {}

        def get(key, *default):
            if key in settings:
                return settings[key]
            if default:
                return default[0]
            raise KeyError(key)

        path = SRC / relative_path
        fake.stream_reads = {}
        fake_spark = SimpleNamespace(
            conf=SimpleNamespace(get=get),
            readStream=FakeReader(fake.tables, fake.stream_reads),
        )
        namespace = {"spark": fake_spark, "__name__": path.stem}
        exec(compile(path.read_text(), str(path), "exec"), namespace)  # noqa: S102
        fake.namespace = namespace
        return fake

    return load
