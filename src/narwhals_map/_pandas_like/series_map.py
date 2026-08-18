from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pyarrow.compute as pc
from narwhals._pandas_like.utils import PandasLikeSeriesNamespace

from narwhals_map._compliant.namespace import MapNamespace

if TYPE_CHECKING:
    from narwhals._pandas_like.series import PandasLikeSeries


class PandasLikeSeriesMapNamespace(PandasLikeSeriesNamespace, MapNamespace["PandasLikeSeries"]):
    def get(self, key: Any) -> "PandasLikeSeries":
        # Map columns are always pyarrow-backed, so run the same `map_lookup`
        # compute function as the Arrow backend on the underlying Arrow array.
        result = self.compliant._apply_pyarrow_compute_func(
            self.native,
            lambda arr: pc.map_lookup(arr, key, "first"),  # pyrefly: ignore [missing-attribute]
        )
        return self.with_native(result).alias(str(key))
