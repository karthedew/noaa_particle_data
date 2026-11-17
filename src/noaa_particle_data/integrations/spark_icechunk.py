"""Spark 4 Python Data Source API adapter (optional pyspark + pyarrow dependency)."""

from __future__ import annotations

import json
from dataclasses import dataclass

# These imports intentionally require the optional Spark/Arrow environment.
from pyspark.sql.datasource import (
    DataSource,
    DataSourceReader,
    InputPartition,
)
from pyspark.sql.pandas.types import from_arrow_type
from pyspark.sql.types import StructField, StructType

from .icechunk_source import IcechunkSource, ReadPartition, ReadPlan
from .polaris import PolarisConfig, PolarisProvider, RepositoryDescriptor

_OPTIONS = {
    "location", "catalog_base_url", "realm", "catalog", "namespace", "repository",
    "token_env", "client_id_env", "client_secret_env", "token_url", "scope", "realm_header",
    "group", "row_dim", "variables", "slices", "branch", "tag", "snapshot_id",
    "partition_rows", "batch_rows", "max_batch_bytes",
}


def _options(raw) -> dict[str, str]:
    options = {key.lower(): value for key, value in raw.items()}
    if set(options) - _OPTIONS:
        raise ValueError("Unknown source options; auth options must name environment variables")
    if "group" not in options:
        raise ValueError("group is required; explicitly use '/' for the root")
    if "location" in options:
        connection_keys = ("catalog_base_url", "realm", "catalog", "namespace", "repository",
                           "token_env", "client_id_env", "client_secret_env", "token_url", "scope",
                           "realm_header")
        if any(key in options for key in connection_keys):
            raise ValueError("Choose a direct FILE location or a Polaris repository")
        # Validation also runs before Spark pickles the explicit-schema path.
        RepositoryDescriptor(options["location"])
    else:
        for key in ("catalog_base_url", "realm", "catalog", "namespace", "repository"):
            if not options.get(key):
                raise ValueError(f"Missing required Polaris option: {key}")
        _polaris_config(options)
    return options


def _polaris_config(options: dict[str, str]) -> PolarisConfig:
    namespace: str | tuple[str, ...] = options["namespace"]
    if namespace.startswith("["):
        namespace = tuple(json.loads(namespace))
    return PolarisConfig(
        options["catalog_base_url"], options["realm"], options["catalog"], namespace,
        token_env=options.get("token_env", "POLARIS_TOKEN"),
        client_id_env=options.get("client_id_env", "POLARIS_CLIENT_ID"),
        client_secret_env=options.get("client_secret_env", "POLARIS_CLIENT_SECRET"),
        token_url=options.get("token_url"), scope=options.get("scope", "PRINCIPAL_ROLE:ALL"),
        realm_header=options.get("realm_header", "Polaris-Realm"),
    )


def _schema(plan: ReadPlan) -> StructType:
    return StructType([
        StructField(array.name, from_arrow_type(field.type), nullable=False,
                    metadata=plan.column_metadata(array))
        for array, field in zip(plan.variables, plan.arrow_schema(), strict=True)
    ])


class PolarisIcechunkDataSource(DataSource):
    """Read an explicit group/projection at a once-resolved immutable snapshot.

    Do not override DataSource.__init__: Spark constructs and pickles this instance
    after schema(), then uses that SAME state in the planning process.
    """

    _plan: ReadPlan

    @classmethod
    def name(cls) -> str:
        return "polaris_icechunk"

    def __getstate__(self) -> dict:
        state = {"options": _options(self.options)}
        if hasattr(self, "_plan"):
            state["_plan"] = self._plan
        return state

    def _pinned_plan(self, schema: StructType | None = None) -> ReadPlan:
        if hasattr(self, "_plan"):
            return self._plan
        options = _options(self.options)
        if "location" in options:
            descriptor = RepositoryDescriptor(options["location"])
        else:
            provider = PolarisProvider(_polaris_config(options))
            descriptor = provider.resolve_repository(options["repository"])
        source = IcechunkSource.pin(
            descriptor, group=options["group"], branch=options.get("branch"),
            tag=options.get("tag"), snapshot_id=options.get("snapshot_id"),
        )
        variables = None
        if "variables" in options:
            text = options["variables"]
            variables = (json.loads(text) if text.startswith("[")
                         else [s.strip() for s in text.split(",")])
            if not isinstance(variables, list) or any(not isinstance(v, str) for v in variables):
                raise ValueError("variables must be a JSON list or comma-separated names")
        elif schema is not None:
            # A user schema bypasses schema(). Its fields are an explicit projection.
            variables = schema.fieldNames()
        raw_slices = json.loads(options.get("slices", "{}"))
        if (not isinstance(raw_slices, dict)
                or any(not isinstance(bounds, list) or len(bounds) != 2
                       for bounds in raw_slices.values())):
            raise ValueError("slices must map dimension names to [start, stop] pairs")
        self._plan = source.plan(
            variables=variables, row_dim=options.get("row_dim", "obs"),
            slices={dim: slice(*bounds) for dim, bounds in raw_slices.items()},
            partition_rows=int(options.get("partition_rows", "65536")),
            batch_rows=int(options.get("batch_rows", "4096")),
            max_batch_bytes=int(options.get("max_batch_bytes", str(64 * 1024 * 1024))),
        )
        return self._plan

    def schema(self) -> StructType:
        return _schema(self._pinned_plan())

    def reader(self, schema: StructType) -> PolarisIcechunkReader:
        plan = self._pinned_plan(schema)
        expected = _schema(plan)
        # Compare logical types, permitting caller nullability/metadata differences.
        if (schema.fieldNames() != expected.fieldNames()
                or [f.dataType.simpleString() for f in schema]
                != [f.dataType.simpleString() for f in expected]):
            raise ValueError("Provided schema does not match pinned variables and nested shapes")
        return PolarisIcechunkReader(plan)


@dataclass(frozen=True)
class IcechunkInputPartition(InputPartition):
    selection: ReadPartition


@dataclass(frozen=True)
class PolarisIcechunkReader(DataSourceReader):
    plan: ReadPlan

    def partitions(self) -> list[IcechunkInputPartition]:
        return [IcechunkInputPartition(partition) for partition in self.plan.partitions()]

    def read(self, partition: InputPartition | None):
        # Spark 4.0 replaces an empty partitions list with [None].
        if partition is None:
            return
        if not isinstance(partition, IcechunkInputPartition):
            raise TypeError("Expected an IcechunkInputPartition from this reader's partitions()")
        yield from self.plan.arrow_batches(partition.selection)
