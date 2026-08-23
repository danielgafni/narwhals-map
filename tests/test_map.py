from typing import Any, Callable, NamedTuple

import duckdb
import ibis.expr.datatypes.core
import narwhals as nw
import pandas as pd
import polars as pl
import polars_map
import pyarrow as pa
from narwhals.typing import Frame
from pytest_cases import fixture, parametrize, parametrize_with_cases

import narwhals_map  # noqa: F401 - triggers monkey-patching

Impl = nw.Implementation

BACKENDS: list[tuple[Impl, bool]] = [
    (Impl.PYARROW, False),
    (Impl.PANDAS, False),
    (Impl.POLARS, False),
    (Impl.POLARS, True),
    (Impl.IBIS, True),
    (Impl.DUCKDB, True),
]

SERIES_BACKENDS: list[Impl] = [Impl.PYARROW, Impl.PANDAS, Impl.POLARS]

# DuckDB exposes every type as a single `DuckDBPyType`, distinguished by `.id`,
# so we assert with a predicate rather than an `isinstance` class check.
EXPECTED_NATIVE_MAP_DTYPE: dict[Impl, Callable[[Any], bool]] = {
    Impl.PYARROW: lambda dtype: isinstance(dtype, pa.MapType),
    Impl.PANDAS: lambda dtype: isinstance(dtype, pd.ArrowDtype) and pa.types.is_map(dtype.pyarrow_dtype),
    Impl.POLARS: lambda dtype: isinstance(dtype, polars_map.Map),
    Impl.IBIS: lambda dtype: isinstance(dtype, ibis.expr.datatypes.core.Map),
    Impl.DUCKDB: lambda dtype: getattr(dtype, "id", None) == "map",
}


def _get_native_col_dtype(
    native: pa.Table | pl.DataFrame | pl.LazyFrame | ibis.Table | duckdb.DuckDBPyRelation,
    col: str,
    impl: Impl,
) -> Any:
    """Extract a column's dtype from a native frame."""
    if impl == Impl.PYARROW:
        return native.schema.field(col).type  # type: ignore[union-attr]
    elif impl == Impl.PANDAS:
        return native[col].dtype  # type: ignore[union-attr]
    elif impl == Impl.IBIS:
        return native.schema()[col]  # type: ignore[union-attr]
    elif impl == Impl.POLARS:
        schema = native.collect_schema() if isinstance(native, pl.LazyFrame) else native.schema  # type: ignore[union-attr]
        return schema[col]
    elif impl == Impl.DUCKDB:
        return native.types[native.columns.index(col)]  # type: ignore[union-attr]
    raise NotImplementedError(f"Implementation {impl} is not supported")


class FrameTestData(NamedTuple):
    df: Frame
    key: Any
    expected: list[Any]


class SeriesTestData(NamedTuple):
    series: nw.Series
    key: Any
    expected: list[Any]


class MapCases:
    def case_string_keys(self) -> tuple[pa.Table, Any, list[Any]]:
        map_array = pa.array(
            [
                [("key1", 1), ("key2", 2)],
                [("key1", 3), ("key2", 4)],
                [("key1", 5)],
            ],
            type=pa.map_(pa.string(), pa.int64()),
        )
        return pa.table({"map_col": map_array}), "key1", [1, 3, 5]

    def case_int_keys(self) -> tuple[pa.Table, Any, list[Any]]:
        map_array = pa.array(
            [
                [(10, "a"), (20, "b")],
                [(10, "c"), (20, "d")],
                [(10, "e")],
            ],
            type=pa.map_(pa.int64(), pa.string()),
        )
        return pa.table({"map_col": map_array}), 10, ["a", "c", "e"]


def _pa_table_to_polars_map(pa_table: pa.Table) -> "pl.DataFrame":
    """Convert a PyArrow table with map columns to a Polars DataFrame using polars_map.Map dtype."""
    return polars_map.from_arrow(pa_table)  # pyrefly: ignore [bad-return]


def _pa_table_to_pandas_arrow(pa_table: pa.Table) -> "pd.DataFrame":
    """Convert a PyArrow table to a pandas DataFrame with pyarrow-backed columns."""
    return pa_table.to_pandas(types_mapper=pd.ArrowDtype)


def _make_native_df(
    pa_table: pa.Table, impl: Impl, lazy: bool
) -> "pl.DataFrame | pl.LazyFrame | pa.Table | ibis.Table | duckdb.DuckDBPyRelation":
    if impl == Impl.PYARROW:
        return pa_table
    elif impl == Impl.PANDAS:
        return _pa_table_to_pandas_arrow(pa_table)
    elif impl == Impl.IBIS:
        import ibis

        return ibis.memtable(pa_table)
    elif impl == Impl.DUCKDB:
        return duckdb.from_arrow(pa_table)
    elif impl == Impl.POLARS:
        df = _pa_table_to_polars_map(pa_table)

        if lazy:
            return df.lazy()
        else:
            return df
    raise NotImplementedError(f"Implementation {impl} is not supported")


@fixture
@parametrize("impl, lazy", BACKENDS)
@parametrize_with_cases("pa_table, key, expected", cases=MapCases)
def map_test_data(pa_table: pa.Table, key: Any, expected: list[Any], impl: Impl, lazy: bool) -> FrameTestData:
    return FrameTestData(df=nw.from_native(_make_native_df(pa_table, impl, lazy)), key=key, expected=expected)


@fixture
@parametrize("impl", SERIES_BACKENDS)
@parametrize_with_cases("pa_table, key, expected", cases=MapCases)
def series_test_data(pa_table: pa.Table, key: Any, expected: list[Any], impl: Impl) -> SeriesTestData:
    if impl == Impl.PYARROW:
        series = nw.from_native(pa_table)["map_col"]
    elif impl == Impl.PANDAS:
        series = nw.from_native(_pa_table_to_pandas_arrow(pa_table))["map_col"]
    else:
        pl_series = _pa_table_to_polars_map(pa_table)["map_col"]  # pyrefly: ignore [bad-index]
        series = nw.from_native(pl_series, series_only=True)
    return SeriesTestData(series=series, key=key, expected=expected)


def test_expr_map_get(map_test_data: FrameTestData) -> None:
    df, key, expected = map_test_data
    result = df.select(nw.col("map_col").map.get(key))  # pyrefly: ignore [missing-attribute]
    if isinstance(result, nw.LazyFrame):
        result = result.collect()
    pa_result = result.to_arrow()
    assert pa_result[str(key)].to_pylist() == expected


def test_series_map_get(series_test_data: SeriesTestData) -> None:
    series, key, expected = series_test_data
    result = series.map.get(key)  # pyrefly: ignore [missing-attribute]
    assert result.to_list() == expected
    assert result.name == str(key)


class NestedMapCases:
    def case_list_values(self) -> tuple[pa.Table, Any, list[Any]]:
        map_array = pa.array(
            [[(1, [10, 20]), (2, [30])], [(1, [40])]],
            type=pa.map_(pa.int64(), pa.list_(pa.int64())),
        )
        return pa.table({"map_col": map_array}), 1, [[10, 20], [40]]

    def case_struct_values(self) -> tuple[pa.Table, Any, list[Any]]:
        map_array = pa.array(
            [
                [(1, {"x": 10, "y": "a"}), (2, {"x": 20, "y": "b"})],
                [(1, {"x": 30, "y": "c"})],
            ],
            type=pa.map_(pa.int64(), pa.struct([("x", pa.int64()), ("y", pa.string())])),
        )
        return pa.table({"map_col": map_array}), 1, [{"x": 10, "y": "a"}, {"x": 30, "y": "c"}]

    def case_nested_map_values(self) -> tuple[pa.Table, Any, list[Any]]:
        map_array = pa.array(
            [
                [(1, [("a", 100)]), (2, [("b", 200)])],
                [(1, [("c", 300)])],
            ],
            type=pa.map_(pa.int64(), pa.map_(pa.string(), pa.int64())),
        )
        return pa.table({"map_col": map_array}), 1, [[("a", 100)], [("c", 300)]]


@fixture
@parametrize("impl, lazy", BACKENDS)
@parametrize_with_cases("pa_table, key, expected", cases=NestedMapCases)
def nested_map_test_data(pa_table: pa.Table, key: Any, expected: list[Any], impl: Impl, lazy: bool) -> tuple[Frame, Any, list[Any]]:
    return nw.from_native(_make_native_df(pa_table, impl, lazy)), key, expected


def test_nested_map_get(nested_map_test_data: tuple[Frame, Any, list[Any]]) -> None:
    df, key, expected = nested_map_test_data
    schema = df.collect_schema() if isinstance(df, nw.LazyFrame) else df.schema
    assert isinstance(schema["map_col"], narwhals_map.Map)

    result = df.select(nw.col("map_col").map.get(key))  # pyrefly: ignore [missing-attribute]
    if isinstance(result, nw.LazyFrame):
        result = result.collect()
    pa_result = result.to_arrow()
    assert pa_result[str(key)].to_pylist() == expected


FROM_DICT_BACKENDS = [Impl.PYARROW, Impl.POLARS]


@fixture
@parametrize("impl", FROM_DICT_BACKENDS)
@parametrize_with_cases("pa_table, key, expected", cases=MapCases)
def from_dict_test_data(pa_table: pa.Table, key: Any, expected: list[Any], impl: Impl) -> tuple[Impl, nw.DataFrame]:
    source_df = nw.from_native(_make_native_df(pa_table, impl, lazy=False))
    map_dtype = source_df.schema["map_col"]
    df = nw.from_dict(
        {"map_col": source_df["map_col"]},
        schema={"map_col": map_dtype},
        backend=impl,  # pyrefly: ignore [bad-argument-type]
    )
    return impl, df


def test_from_dict_with_map_schema(from_dict_test_data: tuple[Impl, nw.DataFrame]) -> None:
    impl, df = from_dict_test_data
    assert isinstance(df.schema["map_col"], narwhals_map.Map)

    native = df.to_native()
    native_dtype = _get_native_col_dtype(native, "map_col", impl)
    assert EXPECTED_NATIVE_MAP_DTYPE[impl](native_dtype)


_TO_NATIVE_PA_TABLE = pa.table(
    {
        "map_col": pa.array(
            [[(1, 10), (2, 20)], [(1, 30), (2, 40)], [(1, 50)]],
            type=pa.map_(pa.int64(), pa.int64()),
        )
    }
)


@fixture
@parametrize("impl, lazy", BACKENDS)
def to_native_test_data(impl: Impl, lazy: bool) -> tuple[Impl, Frame]:
    nw_df = nw.from_native(_make_native_df(_TO_NATIVE_PA_TABLE, impl, lazy))
    return impl, nw_df


def test_to_native_keeps_map(to_native_test_data: tuple[Impl, Frame]) -> None:
    impl, nw_df = to_native_test_data
    result = nw_df.with_columns(nw.col("map_col").map.get(1))  # pyrefly: ignore [missing-attribute]
    assert result.schema["map_col"] == narwhals_map.Map
    assert result.schema["1"].is_integer()
    native = result.to_native()
    map_dtype = _get_native_col_dtype(native, "map_col", impl)
    assert EXPECTED_NATIVE_MAP_DTYPE[impl](map_dtype)


_MAP_DTYPE_PA_TABLE = pa.table({"map_col": pa.array([[("a", 1)]], type=pa.map_(pa.string(), pa.int64()))})


@fixture
@parametrize("impl, lazy", BACKENDS)
def map_dtype_native(impl: Impl, lazy: bool) -> tuple[Impl, Any]:
    native = _make_native_df(_MAP_DTYPE_PA_TABLE, impl, lazy)
    nw_df = nw.from_native(native)
    return impl, nw_df.to_native()


def test_schema_map_dtype(map_dtype_native: tuple[Impl, Any]) -> None:
    impl, native = map_dtype_native
    map_dtype = _get_native_col_dtype(native, "map_col", impl)
    assert EXPECTED_NATIVE_MAP_DTYPE[impl](map_dtype)


# The `preserve_map_polars` gate patches only the Arrow -> Polars bridge, so it does not
# cover the pandas-backed `to_polars` path; pandas is excluded from these checks.
TO_POLARS_BACKENDS: list[tuple[Impl, bool]] = [(impl, lazy) for impl, lazy in BACKENDS if impl != Impl.PANDAS]


@fixture
@parametrize("impl, lazy", TO_POLARS_BACKENDS)
def to_polars_test_data(impl: Impl, lazy: bool) -> Frame:
    return nw.from_native(_make_native_df(_MAP_DTYPE_PA_TABLE, impl, lazy))


def _to_eager(frame: Frame) -> nw.DataFrame:
    return frame.collect() if isinstance(frame, nw.LazyFrame) else frame  # pyrefly: ignore [bad-return]


def test_to_polars_preserves_map_when_enabled(to_polars_test_data: Frame) -> None:
    """Inside `preserve_map_polars()`, `to_polars()` keeps Map columns as `polars_map.Map`."""
    with narwhals_map.preserve_map_polars():
        assert isinstance(_to_eager(to_polars_test_data).to_polars().schema["map_col"], polars_map.Map)


# Only Arrow-derived frames go through the `pl.from_arrow` downgrade; a native
# Polars frame already holds a `polars_map.Map` and preserves it regardless.
ARROW_DERIVED_BACKENDS: list[tuple[Impl, bool]] = [(impl, lazy) for impl, lazy in TO_POLARS_BACKENDS if impl != Impl.POLARS]


@fixture
@parametrize("impl, lazy", ARROW_DERIVED_BACKENDS)
def arrow_derived_test_data(impl: Impl, lazy: bool) -> Frame:
    return nw.from_native(_make_native_df(_MAP_DTYPE_PA_TABLE, impl, lazy))


def test_to_polars_does_not_preserve_map_by_default(arrow_derived_test_data: Frame) -> None:
    """Without `preserve_map_polars`, `to_polars()` keeps narwhals' default (Map not preserved).

    Guards the opt-in contract: importing `narwhals_map` must not silently change
    Arrow -> Polars conversion for unrelated code.
    """
    assert not isinstance(_to_eager(arrow_derived_test_data).to_polars().schema["map_col"], polars_map.Map)


def test_series_to_polars_preserves_map_only_when_enabled() -> None:
    """`Series.to_polars()` preserves the Map type only inside `preserve_map_polars()`."""
    series = nw.from_native(_MAP_DTYPE_PA_TABLE)["map_col"]
    assert not isinstance(series.to_polars().dtype, polars_map.Map)
    with narwhals_map.preserve_map_polars():
        assert isinstance(series.to_polars().dtype, polars_map.Map)


def test_preserve_map_polars_as_decorator() -> None:
    """`preserve_map_polars` also works as a decorator and restores state afterwards."""

    @narwhals_map.preserve_map_polars
    def _read() -> Any:
        return nw.from_native(_MAP_DTYPE_PA_TABLE).to_polars().schema["map_col"]

    assert isinstance(_read(), polars_map.Map)
    assert not narwhals_map.Config.preserve_map_polars


def test_config_global_toggle() -> None:
    """`Config.preserve_map_polars` toggles the behavior process-wide."""
    narwhals_map.Config.preserve_map_polars = True
    try:
        result = nw.from_native(_MAP_DTYPE_PA_TABLE).to_polars().schema["map_col"]
        assert isinstance(result, polars_map.Map)
    finally:
        narwhals_map.Config.preserve_map_polars = False
    assert not isinstance(nw.from_native(_MAP_DTYPE_PA_TABLE).to_polars().schema["map_col"], polars_map.Map)


def test_preserve_map_polars_nested_restore() -> None:
    """Nested scopes restore the enclosing value, not a hard-coded default."""
    assert not narwhals_map.Config.preserve_map_polars
    with narwhals_map.preserve_map_polars():
        assert narwhals_map.Config.preserve_map_polars
        with narwhals_map.preserve_map_polars():
            assert narwhals_map.Config.preserve_map_polars
        assert narwhals_map.Config.preserve_map_polars  # inner exit restores to enclosing True
    assert not narwhals_map.Config.preserve_map_polars


def test_preserve_map_polars_is_context_local() -> None:
    """The switch is backed by a ContextVar, so a thread's scope does not leak out."""
    import threading

    seen_inside = []
    seen_main_during = []

    def worker() -> None:
        with narwhals_map.preserve_map_polars():
            seen_inside.append(narwhals_map.Config.preserve_map_polars)

    assert not narwhals_map.Config.preserve_map_polars
    t = threading.Thread(target=worker)
    t.start()
    t.join()
    seen_main_during.append(narwhals_map.Config.preserve_map_polars)

    assert seen_inside == [True]  # enabled inside the worker thread
    assert seen_main_during == [False]  # never leaked into the main thread


def test_preserve_map_polars_decorator_both_forms() -> None:
    """`@preserve_map_polars` and `@preserve_map_polars()` are equivalent."""

    @narwhals_map.preserve_map_polars
    def bare() -> Any:
        return nw.from_native(_MAP_DTYPE_PA_TABLE).to_polars().schema["map_col"]

    @narwhals_map.preserve_map_polars()
    def called() -> Any:
        return nw.from_native(_MAP_DTYPE_PA_TABLE).to_polars().schema["map_col"]

    assert isinstance(bare(), polars_map.Map)
    assert isinstance(called(), polars_map.Map)
    assert not narwhals_map.Config.preserve_map_polars


@parametrize(
    "value, expected",
    [
        ("1", True),
        ("true", True),
        ("TRUE", True),
        ("yes", True),
        ("on", True),
        ("0", False),
        ("false", False),
        ("", False),
        ("nonsense", False),
    ],
)
def test_env_default(monkeypatch: Any, value: str, expected: bool) -> None:
    """`Config.preserve_map_polars` default is read from NARWHALS_MAP_PRESERVE_MAP_POLARS."""
    from narwhals_map._conversion import _env_default

    monkeypatch.setenv("NARWHALS_MAP_PRESERVE_MAP_POLARS", value)
    assert _env_default() is expected


def test_env_default_unset(monkeypatch: Any) -> None:
    """Defaults to False when the env var is unset."""
    from narwhals_map._conversion import _env_default

    monkeypatch.delenv("NARWHALS_MAP_PRESERVE_MAP_POLARS", raising=False)
    assert _env_default() is False
