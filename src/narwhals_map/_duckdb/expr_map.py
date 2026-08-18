from __future__ import annotations

from typing import TYPE_CHECKING, Any

from narwhals._compliant import LazyExprNamespace
from narwhals._duckdb.utils import F, lit

from narwhals_map._compliant.namespace import MapNamespace

if TYPE_CHECKING:
    from narwhals._duckdb.expr import DuckDBExpr


class DuckDBExprMapNamespace(LazyExprNamespace["DuckDBExpr"], MapNamespace["DuckDBExpr"]):
    def get(self, key: Any) -> DuckDBExpr:
        # DuckDB maps have unique keys, but `map_extract` returns a list as a
        # uniform 0-or-1 result (`[]` when the key is absent, `[value]` when
        # present); take the first element to get the scalar value (or NULL).
        return self.compliant._with_elementwise(lambda expr: F("list_extract", F("map_extract", expr, lit(key)), lit(1))).alias(str(key))
