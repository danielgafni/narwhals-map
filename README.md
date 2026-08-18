# narwhals-map

[![PyPI](https://img.shields.io/pypi/v/narwhals-map)](https://pypi.org/project/narwhals-map/)

An experimental Narwhals plugin adding a `.map` accessor namespace for the `Map` datatype.

> [!TIP]
> See [`narwhals-dev/narwhals#3525`](https://github.com/narwhals-dev/narwhals/issues/3525) issue for more info.

The `Map` datatype is recognized natively by Narwhals; this plugin adds the `.map`
expression/series namespace (e.g. `.map.get()`).

`Map` is natively supported across all backends except for Polars.

Supported Narwhals backends:
  - Arrow
  - DuckDB
  - Ibis
  - pandas (pyarrow-backed columns)
  - Polars (via [`polars-map`](https://pypi.org/project/polars-map/))

Currently monkey-patches Narwhals to expose a new `nw.col.map` namespace.

## Installation

```console
$ uv add narwhals-map
```

## Usage

```python
import narwhals as nw
import narwhals_map  # registers the .map namespace (Map dtype is native to narwhals)

df = nw.from_native(native_df)  # use polars_map.Map for Polars-backed frames
result = df.select(nw.col("map_col").map.get("key1"))
```

### Preserving the `Map` dtype when converting to Polars

Polars has no native `Map` type, so Narwhals' `to_polars()` converts an Arrow `map<>`
column to `list<struct(key,value)>`. `narwhals_map` provides an opt-in switch to produce `polars_map.Map` instead.

Enable it for a single conversion:

```python
import narwhals_map

with narwhals_map.preserve_map_polars():
    df = frame.to_polars()  # `Map` columns kept as `polars_map.Map`
```

As a decorator:

```python
@narwhals_map.preserve_map_polars
def load() -> pl.DataFrame:
    return frame.to_polars()
```

Or process-wide:

```python
narwhals_map.Config.preserve_map_polars = True
```

Via environment variable:

```console
$ export NARWHALS_MAP_PRESERVE_MAP_POLARS=1
```

The switch is backed by a `ContextVar`, so it is isolated per thread / async task.
