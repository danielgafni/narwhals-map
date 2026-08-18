"""Opt-in gate for preserving the `Map` dtype when converting to Polars.

Narwhals' Arrow -> Polars conversion (`to_polars`) uses `pl.from_arrow`. Polars has
no native `Map` type, so an Arrow `map<>` column is downgraded to `list<struct>`.
This module can route that conversion through `polars-map` so `Map` columns
materialise as `polars_map.Map` instead.

Because it changes conversion results, it is opt-in — importing `narwhals_map` never
changes conversion behavior on its own. It only affects Polars conversions (the only
backend without a native `Map`); Arrow and Ibis are unaffected.

Examples:
    Enable it for a single conversion:

        import narwhals_map

        with narwhals_map.preserve_map_polars():
            df = frame.to_polars()  # `Map` columns kept as `polars_map.Map`

    As a decorator (no parentheses needed):

        @narwhals_map.preserve_map_polars
        def load() -> pl.DataFrame:
            return frame.to_polars()

    Enable it process-wide (e.g. once per test session):

        narwhals_map.Config.preserve_map_polars = True

    Or set the default from the environment before import:

        NARWHALS_MAP_PRESERVE_MAP_POLARS=1
"""

from __future__ import annotations

import os
from contextlib import ContextDecorator
from contextvars import ContextVar, Token
from typing import TYPE_CHECKING, Any, TypeVar, overload

if TYPE_CHECKING:
    from collections.abc import Callable

_F = TypeVar("_F", bound="Callable[..., Any]")

_ENV_VAR = "NARWHALS_MAP_PRESERVE_MAP_POLARS"


def _env_default() -> bool:
    """Default for `preserve_map_polars`, read from the `NARWHALS_MAP_PRESERVE_MAP_POLARS` env var."""
    return os.environ.get(_ENV_VAR, "").strip().lower() in {"1", "true", "yes", "on"}


_PRESERVE_MAP_POLARS: ContextVar[bool] = ContextVar("narwhals_map_preserve_map_polars", default=_env_default())


class _Config:
    """Global narwhals-map configuration (a singleton exposed as `narwhals_map.Config`)."""

    @property
    def preserve_map_polars(self) -> bool:
        """Whether Arrow -> Polars conversions reconstruct `polars_map.Map` (default `False`).

        Backed by a `ContextVar`, so assignments are scoped to the current thread /
        async task. Prefer the `preserve_map_polars` context manager for temporary changes.

        Example:
            narwhals_map.Config.preserve_map_polars = True
        """
        return _PRESERVE_MAP_POLARS.get()

    @preserve_map_polars.setter
    def preserve_map_polars(self, value: bool) -> None:
        _PRESERVE_MAP_POLARS.set(value)


Config = _Config()


class _PreserveMapPolars(ContextDecorator):
    """Preserve the `Map` dtype across Polars conversions in a scope.

    Usable as a context manager or a decorator (with or without parentheses); the
    previous value is restored on exit via the `ContextVar` token, so it nests and is
    safe under concurrency.

    Examples:
        with narwhals_map.preserve_map_polars():
            df = frame.to_polars()

        @narwhals_map.preserve_map_polars
        def load() -> pl.DataFrame:
            return frame.to_polars()
    """

    _token: Token[bool]

    @overload
    def __call__(self, func: None = None) -> _PreserveMapPolars: ...
    @overload
    def __call__(self, func: _F) -> _F: ...
    def __call__(self, func: Callable[..., Any] | None = None) -> Any:
        # `preserve_map_polars(...)` with no function returns a fresh scope, so both
        # `with preserve_map_polars():` and `@preserve_map_polars()` work; passing a
        # function decorates it directly (preserving its signature), so bare
        # `@preserve_map_polars` works too.
        if func is None:
            return _PreserveMapPolars()
        return super().__call__(func)

    def _recreate_cm(self) -> _PreserveMapPolars:
        return _PreserveMapPolars()

    def __enter__(self) -> _PreserveMapPolars:
        self._token = _PRESERVE_MAP_POLARS.set(True)
        return self

    def __exit__(self, *exc: object) -> bool:
        _PRESERVE_MAP_POLARS.reset(self._token)
        return False


preserve_map_polars = _PreserveMapPolars()


def apply() -> None:
    """Install the gated Arrow -> Polars conversion patch (no-op if polars-map is absent)."""
    try:
        import polars_map as _polars_map
        from narwhals._arrow.dataframe import ArrowDataFrame
        from narwhals._arrow.series import ArrowSeries
    except ImportError:
        return

    _orig_df_to_polars = ArrowDataFrame.to_polars
    _orig_series_to_polars = ArrowSeries.to_polars

    def _df_to_polars(self):  # type: ignore[no-untyped-def]
        if _PRESERVE_MAP_POLARS.get():
            return _polars_map.from_arrow(self.native)
        return _orig_df_to_polars(self)

    def _series_to_polars(self):  # type: ignore[no-untyped-def]
        if _PRESERVE_MAP_POLARS.get():
            return _polars_map.from_arrow_array(self.native)
        return _orig_series_to_polars(self)

    ArrowDataFrame.to_polars = _df_to_polars  # type: ignore[attr-defined]
    ArrowSeries.to_polars = _series_to_polars  # type: ignore[attr-defined]
