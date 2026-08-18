"""Static-typing guarantees for the public API.

`assert_type` (the enforcing sibling of `reveal_type`) errors under `pyrefly check`
if a type regresses; at runtime it is a no-op, so these also pass under pytest.
"""

from typing_extensions import assert_type

import narwhals_map


@narwhals_map.preserve_map_polars
def _decorated_bare(x: int) -> str:
    return str(x)


@narwhals_map.preserve_map_polars()
def _decorated_called(x: int, *, flag: bool = False) -> list[int]:
    return [x]


def test_decorator_preserves_signature() -> None:
    # Were the signature erased, these calls would be typed `Any` and the
    # `assert_type(..., <concrete>)` checks would fail `pyrefly check`.
    # (`reveal_type(_decorated_bare)` shows `(x: int) -> str`.)
    assert_type(_decorated_bare(1), str)
    assert_type(_decorated_called(1, flag=True), list[int])
