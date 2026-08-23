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
        # Build the result Series straight from the Arrow type via `pd.ArrowDtype`
        # rather than narwhals' `narwhals_to_native_dtype`, which cannot express a
        # nested `Map` value type as a pandas dtype.
        native = self.native
        result_arr = pc.map_lookup(native.array._pa_array, key, "first")  # pyrefly: ignore [missing-attribute]
        ns = self.compliant._implementation.to_native_namespace()
        result = type(native)(result_arr, dtype=ns.ArrowDtype(result_arr.type), index=native.index, name=native.name)
        return self.with_native(result).alias(str(key))
