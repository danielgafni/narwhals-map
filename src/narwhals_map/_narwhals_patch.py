"""Monkey-patch narwhals to expose the `.map` accessor namespace.

The `Map` dtype itself is recognised natively by narwhals (>=2.24), so no dtype
patching is needed here — only the `.map` expression/series namespace (and the
Polars `to_arrow` bridge) live in this plugin.
"""

from narwhals.expr import Expr
from narwhals.series import Series

from narwhals_map.expr_map import ExprMapNamespace
from narwhals_map.series_map import SeriesMapNamespace

# --- Public API namespace patches (always available) ---

Expr.map = property(lambda self: ExprMapNamespace(self))  # type: ignore[attr-defined]
Series.map = property(lambda self: SeriesMapNamespace(self))  # type: ignore[attr-defined]

# --- PyArrow backend (optional) ---

try:
    from narwhals._arrow.series import ArrowSeries
    from narwhals._compliant.expr import EagerExpr

    from narwhals_map._arrow.expr_map import ArrowExprMapNamespace
    from narwhals_map._arrow.series_map import ArrowSeriesMapNamespace

    ArrowSeries.map = property(lambda self: ArrowSeriesMapNamespace(self))  # type: ignore[attr-defined]
    EagerExpr.map = property(lambda self: ArrowExprMapNamespace(self))  # type: ignore[attr-defined]
except ImportError:
    pass

# --- pandas-like backend (optional; map columns are always pyarrow-backed) ---

try:
    from narwhals._pandas_like.series import PandasLikeSeries

    from narwhals_map._pandas_like.series_map import PandasLikeSeriesMapNamespace

    PandasLikeSeries.map = property(lambda self: PandasLikeSeriesMapNamespace(self))  # type: ignore[attr-defined]
except ImportError:
    pass

# --- Polars backend (optional) ---

try:
    import polars_map as _polars_map
    from narwhals._polars.dataframe import PolarsDataFrame
    from narwhals._polars.expr import PolarsExpr
    from narwhals._polars.series import PolarsSeries

    from narwhals_map._polars.expr_map import PolarsExprMapNamespace
    from narwhals_map._polars.series_map import PolarsSeriesMapNamespace

    PolarsExpr.map = property(lambda self: PolarsExprMapNamespace(self))  # type: ignore[attr-defined]
    PolarsSeries.map = property(lambda self: PolarsSeriesMapNamespace(self))  # type: ignore[attr-defined]

    # Polars' native `to_arrow` emits a `large_list<struct>` with extension
    # metadata rather than a real Arrow `map<>` type, so bridge through
    # `polars-map` to preserve the Map type when materialising to Arrow.
    def _polars_df_to_arrow(self):  # type: ignore[no-untyped-def]
        return _polars_map.to_arrow(self.native)

    PolarsDataFrame.to_arrow = _polars_df_to_arrow  # type: ignore[attr-defined]

    def _polars_series_to_arrow(self):  # type: ignore[no-untyped-def]
        return _polars_map.to_arrow_array(self.native)

    PolarsSeries.to_arrow = _polars_series_to_arrow  # type: ignore[attr-defined]

    # The reverse bridge: narwhals' Arrow -> Polars conversion uses
    # `pl.from_arrow`, which has no Polars `Map` type to target and downgrades an
    # Arrow `map<>` to `list<struct>`. Route through `polars-map` so Map columns
    # materialise as `polars_map.Map` instead of losing their type.
    from narwhals._arrow.dataframe import ArrowDataFrame
    from narwhals._arrow.series import ArrowSeries as _ArrowSeries

    def _arrow_df_to_polars(self):  # type: ignore[no-untyped-def]
        return _polars_map.from_arrow(self.native)

    ArrowDataFrame.to_polars = _arrow_df_to_polars  # type: ignore[attr-defined]

    def _arrow_series_to_polars(self):  # type: ignore[no-untyped-def]
        return _polars_map.from_arrow_array(self.native)

    _ArrowSeries.to_polars = _arrow_series_to_polars  # type: ignore[attr-defined]
except ImportError:
    pass

# --- Ibis backend (optional) ---

try:
    from narwhals._ibis.expr import IbisExpr

    from narwhals_map._ibis.expr_map import IbisExprMapNamespace

    IbisExpr.map = property(lambda self: IbisExprMapNamespace(self))  # type: ignore[attr-defined]
except ImportError:
    pass

# --- DuckDB backend (optional) ---

try:
    from narwhals._duckdb.expr import DuckDBExpr

    from narwhals_map._duckdb.expr_map import DuckDBExprMapNamespace

    DuckDBExpr.map = property(lambda self: DuckDBExprMapNamespace(self))  # type: ignore[attr-defined]
except ImportError:
    pass
