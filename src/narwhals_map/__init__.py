from narwhals import Map

import narwhals_map._narwhals_patch  # noqa: E402, F401 - patches the `.map` namespace at import time
from narwhals_map._conversion import Config, preserve_map_polars
from narwhals_map._conversion import apply as _apply_conversion_gate
from narwhals_map._version import __version__

_apply_conversion_gate()

__all__ = ["Map", "Config", "preserve_map_polars", "__version__"]
