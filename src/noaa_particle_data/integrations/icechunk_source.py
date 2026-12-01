"""Engine-independent, native Icechunk/Zarr metadata and bounded row-view reads.

This module knows dimensions and index ranges, not NOAA timestamps or provenance
indexes. A row view selects one dimension; all remaining dimensions stay nested.
"""

from __future__ import annotations

import json
import math
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, cast

import numpy as np
import zarr

from .polaris import RepositoryDescriptor


@dataclass(frozen=True)
class ArrayMetadata:
    name: str
    dimensions: tuple[str, ...]
    shape: tuple[int, ...]
    chunks: tuple[int, ...]
    dtype: str
    attributes_json: str


@dataclass(frozen=True)
class IndexRange:
    dimension: str
    start: int
    stop: int

    @property
    def size(self) -> int:
        return self.stop - self.start

    def as_slice(self) -> slice:
        return slice(self.start, self.stop)


@dataclass(frozen=True)
class ReadPartition:
    snapshot_id: str
    group: str
    selections: tuple[IndexRange, ...]


def _dtype_name(dtype: np.dtype) -> str:
    if dtype.kind in {"U", "T"}:
        return "string"
    if dtype.kind == "S":
        return "binary"
    return dtype.name


@dataclass(frozen=True)
class IcechunkSource:
    """One explicit Zarr group at an immutable snapshot. No native clients retained."""

    repository: RepositoryDescriptor
    snapshot_id: str
    group: str
    arrays: tuple[ArrayMetadata, ...]

    @classmethod
    def pin(cls, repository: RepositoryDescriptor, *, group: str,
            branch: str | None = None, tag: str | None = None,
            snapshot_id: str | None = None) -> IcechunkSource:
        if sum(value is not None for value in (branch, tag, snapshot_id)) > 1:
            raise ValueError("Choose exactly one of branch, tag, or snapshot_id")
        if any(value == "" for value in (branch, tag, snapshot_id)):
            raise ValueError("Ref names and snapshot IDs must be nonempty")
        if not group or any(part in {".", ".."} for part in group.split("/")):
            raise ValueError("Select an explicit Zarr group ('/' selects the root)")
        group = group.strip("/")
        repo = repository.open_repository()
        session = repo.readonly_session(
            branch=branch or ("main" if tag is None and snapshot_id is None else None),
            tag=tag, snapshot_id=snapshot_id,
        )
        dataset = zarr.open_group(session.store, path=group, mode="r")
        arrays = []
        for name, array in sorted(dataset.arrays()):
            dims: Any = array.metadata.to_dict().get("dimension_names")
            if dims is None:
                dims = array.attrs.get("_ARRAY_DIMENSIONS", () if array.ndim == 0 else None)
            if (not isinstance(dims, (list, tuple)) or len(dims) != array.ndim
                    or any(not isinstance(dim, str) or not dim for dim in dims)
                    or len(set(dims)) != len(dims)):
                raise ValueError(f"Array {name!r} needs unique named dimensions for a row view")
            arrays.append(ArrayMetadata(
                name, tuple(cast(Sequence[str], dims)), tuple(array.shape), tuple(array.chunks),
                _dtype_name(array.dtype), json.dumps(dict(array.attrs)),
            ))
        if not arrays:
            raise ValueError("Selected group has no arrays; select a dataset group explicitly")
        return cls(repository, session.snapshot_id, group, tuple(arrays))

    def open_group(self) -> zarr.Group:
        session = self.repository.open_repository().readonly_session(snapshot_id=self.snapshot_id)
        return zarr.open_group(session.store, path=self.group, mode="r")

    def open_xarray(self):
        """A lazy n-D view of the SAME pin, preserving raw integer/fill/string values."""
        import xarray as xr

        session = self.repository.open_repository().readonly_session(snapshot_id=self.snapshot_id)
        return xr.open_zarr(session.store, group=self.group, consolidated=False, chunks=None,
                            mask_and_scale=False, decode_times=False)

    def plan(self, *, variables: Sequence[str] | None = None, row_dim: str = "time",
             slices: Mapping[str, slice] | None = None, partition_rows: int = 65_536,
             batch_rows: int = 4096, max_batch_bytes: int = 64 * 1024 * 1024) -> ReadPlan:
        """Select variables and half-open, unit-stride dimension ranges before reading."""
        if min(partition_rows, batch_rows, max_batch_bytes) <= 0:
            raise ValueError("partition_rows, batch_rows, and max_batch_bytes must be positive")
        by_name = {array.name: array for array in self.arrays}
        names = tuple(by_name) if variables is None else tuple(variables)
        if not names or len(set(names)) != len(names):
            raise ValueError("Select at least one variable, without duplicates")
        missing = set(names) - by_name.keys()
        if missing:
            raise ValueError(f"Variables absent from this snapshot/group: {sorted(missing)}")
        selected = tuple(by_name[name] for name in names)
        dimensions: dict[str, int] = {}
        for array in self.arrays:
            for dim, size in zip(array.dimensions, array.shape, strict=True):
                if dim in dimensions and dimensions[dim] != size:
                    raise ValueError(f"Inconsistent lengths for dimension {dim!r} in this group")
                dimensions[dim] = size
        if row_dim not in dimensions:
            raise ValueError(f"Row dimension {row_dim!r} is absent; set row_dim for this n-D group")
        used = {row_dim} | {dim for array in selected for dim in array.dimensions}
        slices = slices or {}
        if set(slices) - used:
            raise ValueError("Slices refer to dimensions outside the selected variables/row_dim")
        selections = []
        for dim in sorted(used):
            selector = slices.get(dim, slice(None))
            if not isinstance(selector, slice) or selector.step not in {None, 1}:
                raise ValueError("Only unit-stride slices are supported")
            start = 0 if selector.start is None else selector.start
            stop = dimensions[dim] if selector.stop is None else selector.stop
            if (type(start) is not int or type(stop) is not int
                    or not 0 <= start <= stop <= dimensions[dim]):
                raise ValueError(f"Invalid half-open index range for dimension {dim!r}")
            selections.append(IndexRange(dim, start, stop))
        for array in selected:
            _column_dtype(array.dtype)  # Fail unsupported/lossy types before scheduling work.
        return ReadPlan(self, selected, row_dim, tuple(selections),
                        partition_rows, batch_rows, max_batch_bytes)


def _column_dtype(dtype: str) -> str:
    # Spark has no unsigned integer type. Widen exactly, and reject uint64 rather
    # than converting large integers to doubles. Float16 widens exactly as well.
    widened = {"uint8": "int16", "uint16": "int32", "uint32": "int64", "float16": "float32"}
    result = widened.get(dtype, dtype)
    if result not in {"bool", "int8", "int16", "int32", "int64", "float32", "float64",
                       "string", "binary"}:
        raise ValueError(f"Unsupported row-view dtype {dtype!r}; use the native n-D view")
    return result


@dataclass(frozen=True)
class ReadPlan:
    source: IcechunkSource
    variables: tuple[ArrayMetadata, ...]
    row_dim: str
    selections: tuple[IndexRange, ...]
    partition_rows: int
    batch_rows: int
    max_batch_bytes: int

    def partitions(self) -> list[ReadPartition]:
        """Split at selected arrays' row-chunk boundaries, with a hard row cap.

        Equal chunk grids align exactly. Different grids use their union; a chunk
        shared by two tasks can be read twice. Selection edges and the cap can
        split chunks. Neither a Cartesian grid nor a full-array scan is planned.
        """
        row = next(item for item in self.selections if item.dimension == self.row_dim)
        chunks = {array.chunks[array.dimensions.index(self.row_dim)] for array in self.variables
                  if self.row_dim in array.dimensions}
        result = []
        start = row.start
        while start < row.stop:
            stop = min(row.stop, start + self.partition_rows,
                       *((start // chunk + 1) * chunk for chunk in chunks))
            selections = tuple(IndexRange(item.dimension, start, stop)
                               if item.dimension == self.row_dim else item
                               for item in self.selections)
            result.append(ReadPartition(self.source.snapshot_id, self.source.group, selections))
            start = stop
        return result

    def column_metadata(self, array: ArrayMetadata) -> dict[str, Any]:
        sizes = {item.dimension: item.size for item in self.selections}
        return {
            "dims": list(array.dimensions),
            "value_dims": [dim for dim in array.dimensions if dim != self.row_dim],
            "shape": list(array.shape),
            "selected_shape": [sizes[dim] for dim in array.dimensions],
            "chunks": list(array.chunks),
            "zarr_dtype": array.dtype,
            "zarr_attrs": json.loads(array.attributes_json),
            "row_dimension": self.row_dim,
            "icechunk.snapshot_id": self.source.snapshot_id,
            "icechunk.group": self.source.group,
        }

    def arrow_schema(self):
        import pyarrow as pa  # Optional Arrow extra; native-only reads never import it.

        fields = []
        for array in self.variables:
            dtype = _column_dtype(array.dtype)
            value_type = pa.bool_() if dtype == "bool" else getattr(pa, dtype)()
            for _ in (dim for dim in array.dimensions if dim != self.row_dim):
                value_type = pa.list_(value_type)
            metadata = {key: json.dumps(value).encode()
                        for key, value in self.column_metadata(array).items()}
            fields.append(pa.field(array.name, value_type, nullable=False, metadata=metadata))
        return pa.schema(fields)

    def _row_range(self, partition: ReadPartition) -> IndexRange:
        if (partition.snapshot_id != self.source.snapshot_id or partition.group != self.source.group
                or len(partition.selections) != len(self.selections)):
            raise ValueError("Partition does not belong to this pinned plan")
        for planned, actual in zip(self.selections, partition.selections, strict=True):
            if (planned.dimension != actual.dimension
                    or not planned.start <= actual.start <= actual.stop <= planned.stop
                    or (planned.dimension != self.row_dim and planned != actual)):
                raise ValueError("Partition selections do not belong to this plan")
        return next(item for item in partition.selections if item.dimension == self.row_dim)

    def _batch_size(self) -> int:
        sizes = {item.dimension: item.size for item in self.selections}
        estimate = 0
        for array in self.variables:
            elements = math.prod(sizes[dim] for dim in array.dimensions if dim != self.row_dim)
            dtype = _column_dtype(array.dtype)
            itemsize = 32 if dtype in {"string", "binary"} else np.dtype(dtype).itemsize
            # Include list offsets/validity overhead in the initial estimate.
            estimate += max(1, elements) * (itemsize + 8)
        return max(1, min(self.batch_rows, self.max_batch_bytes // max(1, estimate)))

    def numpy_batches(self, partition: ReadPartition) -> Iterator[dict[str, np.ndarray]]:
        """Bounded raw reads for engine adapters. Each column has rows on axis zero."""
        row = self._row_range(partition)
        if row.size == 0:
            return
        group = self.source.open_group()  # Worker-local native clients, pinned by ID.
        batch_size = self._batch_size()
        for start in range(row.start, row.stop, batch_size):
            stop = min(start + batch_size, row.stop)
            selectors = {item.dimension: item.as_slice() for item in partition.selections}
            selectors[self.row_dim] = slice(start, stop)
            result = {}
            for metadata in self.variables:
                array = group[metadata.name]
                assert isinstance(array, zarr.Array)
                values = np.asarray(array[tuple(selectors[dim] for dim in metadata.dimensions)])
                if self.row_dim in metadata.dimensions:
                    values = np.moveaxis(values, metadata.dimensions.index(self.row_dim), 0)
                else:
                    values = np.broadcast_to(values, (stop - start, *values.shape))
                result[metadata.name] = values
            yield result

    def arrow_batches(self, partition: ReadPartition):
        """Yield actual RecordBatches, bounded by rows AND logical Arrow bytes.

        The byte cap applies to RecordBatch.nbytes, not compressed-chunk
        decompression or Python overhead. A single row over the cap fails explicitly.
        """
        import pyarrow as pa

        schema = self.arrow_schema()
        for values in self.numpy_batches(partition):
            columns = [pa.array(values[field.name].tolist(), type=field.type) for field in schema]
            batch = pa.RecordBatch.from_arrays(columns, schema=schema)
            yield from _bounded_arrow(batch, self.max_batch_bytes)


def _bounded_arrow(batch, limit: int):
    if batch.nbytes <= limit:
        yield batch
    elif batch.num_rows <= 1:
        raise ValueError("A single row exceeds max_batch_bytes; slice its non-row dimensions")
    else:
        middle = batch.num_rows // 2
        yield from _bounded_arrow(batch.slice(0, middle), limit)
        yield from _bounded_arrow(batch.slice(middle), limit)
