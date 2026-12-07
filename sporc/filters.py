"""
Column filters: the ``where=`` argument.

One small language for every place that filters rows -- the episode and podcast
catalogs, the turn and word trees, the speaker table -- so that a filter
written against one reads the same against another::

    where={
        "topic_type": "mental_health",            # equals
        "derived_category": ["fringe", "core"],    # any of
        "duration_seconds": (600, None),           # range, inclusive; None is open
        "ep_subtopics": "nutrition",               # list column: contains
        "block_kind": {"not_in": ["inserted_ad", "show_intro"]},
        "transcript_model": {"is_null": False},
    }

A dict value spells the operation out. The keys are ``eq``, ``ne``, ``in``,
``not_in``, ``gt``, ``ge``, ``lt``, ``le``, ``contains`` (case-insensitive
substring) and ``is_null``. Several keys in one dict must all hold.

On a list-typed column (``ep_subtopics``, ``host_names``), ``eq`` and a bare
value mean "the list contains it", ``in`` means "contains any of these" and
``not_in`` "contains none of them".

Column names are checked before anything is read. An unknown one raises
``ValueError`` with the closest matches, for the same reason the frame API
checks ``columns=``: a filter that silently matches nothing looks like a
finding.
"""

import difflib
from typing import Any, Dict, Iterable, List, Mapping, Optional, Tuple

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

_OPS = frozenset({"eq", "ne", "in", "not_in", "gt", "ge", "lt", "le",
                  "contains", "is_null"})


def check_columns(where: Optional[Mapping[str, Any]], available: Iterable[str],
                  what: str) -> None:
    """Raise ``ValueError`` if *where* names a column not in *available*."""
    if not where:
        return
    available = list(available)
    unknown = [c for c in where if c not in available]
    if not unknown:
        return
    parts = []
    for c in unknown:
        close = difflib.get_close_matches(c, available, n=2)
        parts.append(f"{c!r}" + (f" (did you mean {', '.join(close)}?)"
                                 if close else ""))
    raise ValueError(f"Unknown column(s) in where= for {what}: "
                     f"{'; '.join(parts)}. Available: {', '.join(available)}.")


def normalize(spec: Any) -> Dict[str, Any]:
    """Turn one column's filter value into an explicit ``{op: operand}`` dict."""
    if isinstance(spec, Mapping):
        bad = set(spec) - _OPS
        if bad:
            raise ValueError(
                f"Unknown filter operation(s) {sorted(bad)}; use "
                f"{', '.join(sorted(_OPS))}.")
        return dict(spec)
    if isinstance(spec, tuple):
        if len(spec) != 2:
            raise ValueError(
                "A tuple filter is a (low, high) range; got "
                f"{len(spec)} values. Use a list for 'any of these'.")
        lo, hi = spec
        out: Dict[str, Any] = {}
        if lo is not None:
            out["ge"] = lo
        if hi is not None:
            out["le"] = hi
        return out
    if isinstance(spec, (list, set, frozenset)):
        return {"in": list(spec)}
    if hasattr(spec, "tolist") and not isinstance(spec, (str, bytes)):
        # numpy arrays and pandas Series: membership, like a list.
        return {"in": list(spec.tolist())}
    if spec is None:
        return {"is_null": True}
    return {"eq": spec}


def _value_set(values: List[Any], type_: pa.DataType) -> pa.Array:
    try:
        return pa.array(values, type=type_)
    except (pa.ArrowInvalid, pa.ArrowTypeError, TypeError):
        return pa.array(values)


def _bool_numpy(mask) -> np.ndarray:
    if isinstance(mask, pa.ChunkedArray):
        mask = mask.combine_chunks() if mask.num_chunks != 1 else \
            (mask.chunk(0) if mask.num_chunks else pa.array([], pa.bool_()))
    return pc.fill_null(mask, False).to_numpy(zero_copy_only=False)


def _list_mask(column, op: str, operand: Any) -> np.ndarray:
    """Membership tests on a list-typed column."""
    if isinstance(column, pa.ChunkedArray):
        column = column.combine_chunks() if column.num_chunks != 1 else \
            (column.chunk(0) if column.num_chunks else
             pa.array([], column.type))
    n = len(column)
    if op in ("eq", "in", "not_in"):
        values = operand if op != "eq" else [operand]
        flat = pc.list_flatten(column)
        parents = pc.list_parent_indices(column).to_numpy()
        hit = _bool_numpy(pc.is_in(flat, value_set=_value_set(
            list(values), flat.type)))
        out = np.zeros(n, dtype=bool)
        out[parents[hit]] = True
        if op == "not_in":
            return ~out
        return out
    if op == "ne":
        return ~_list_mask(column, "eq", operand)
    if op == "is_null":
        null = _bool_numpy(pc.is_null(column))
        empty = _bool_numpy(pc.equal(pc.list_value_length(column), 0))
        isnull = null | empty
        return isnull if operand else ~isnull
    if op == "contains":
        flat = pc.list_flatten(column)
        parents = pc.list_parent_indices(column).to_numpy()
        hit = _bool_numpy(pc.match_substring(flat, str(operand),
                                             ignore_case=True))
        out = np.zeros(n, dtype=bool)
        out[parents[hit]] = True
        return out
    raise ValueError(f"{op!r} is not supported on list column")


def column_mask(column, spec: Any) -> np.ndarray:
    """Boolean numpy mask of the rows of *column* that satisfy *spec*."""
    ops = normalize(spec)
    n = len(column)
    mask = np.ones(n, dtype=bool)
    is_list = pa.types.is_list(column.type) or \
        pa.types.is_large_list(column.type)
    for op, operand in ops.items():
        if is_list:
            mask &= _list_mask(column, op, operand)
            continue
        if op == "is_null":
            m = _bool_numpy(pc.is_null(column, nan_is_null=True))
            mask &= m if operand else ~m
        elif op == "in":
            mask &= _bool_numpy(pc.is_in(column, value_set=_value_set(
                list(operand), column.type)))
        elif op == "not_in":
            hit = _bool_numpy(pc.is_in(column, value_set=_value_set(
                list(operand), column.type)))
            mask &= ~hit & _bool_numpy(pc.is_valid(column))
        elif op == "contains":
            mask &= _bool_numpy(pc.match_substring(
                column, str(operand), ignore_case=True))
        else:
            fn = {"eq": pc.equal, "ne": pc.not_equal, "gt": pc.greater,
                  "ge": pc.greater_equal, "lt": pc.less,
                  "le": pc.less_equal}[op]
            mask &= _bool_numpy(fn(column, _scalar(operand, column.type)))
    return mask


def _scalar(value: Any, type_: pa.DataType):
    try:
        return pa.scalar(value, type=type_)
    except (pa.ArrowInvalid, pa.ArrowTypeError, TypeError):
        return value


def table_mask(table: pa.Table, where: Optional[Mapping[str, Any]],
               what: str = "table") -> np.ndarray:
    """Rows of *table* satisfying every entry of *where*."""
    mask = np.ones(table.num_rows, dtype=bool)
    if not where:
        return mask
    check_columns(where, table.column_names, what)
    for name, spec in where.items():
        mask &= column_mask(table.column(name), spec)
    return mask


def filter_table(table: pa.Table, where: Optional[Mapping[str, Any]],
                 what: str = "table") -> pa.Table:
    """*table* with only the rows satisfying *where*."""
    if not where:
        return table
    return table.filter(pa.array(table_mask(table, where, what)))


def to_expression(where: Optional[Mapping[str, Any]], schema: pa.Schema
                  ) -> Tuple[Optional[Any], Dict[str, Any]]:
    """
    Split *where* into a ``pyarrow.dataset`` expression and a remainder.

    The expression is pushed into the scan, so rows that fail it are never
    materialized and row groups whose statistics rule them out are skipped.
    What cannot be expressed that way -- list columns, ``contains`` -- comes
    back as a remainder for :func:`filter_table` to apply after the read.
    """
    import pyarrow.dataset as pads

    if not where:
        return None, {}
    expr = None
    rest: Dict[str, Any] = {}
    names = set(schema.names)
    for name, spec in where.items():
        if name not in names:
            rest[name] = spec
            continue
        type_ = schema.field(name).type
        ops = normalize(spec)
        if pa.types.is_list(type_) or pa.types.is_large_list(type_) or \
                "contains" in ops:
            rest[name] = spec
            continue
        f = pads.field(name)
        for op, operand in ops.items():
            if op == "eq":
                e = f == operand
            elif op == "ne":
                e = f != operand
            elif op == "gt":
                e = f > operand
            elif op == "ge":
                e = f >= operand
            elif op == "lt":
                e = f < operand
            elif op == "le":
                e = f <= operand
            elif op == "in":
                e = f.isin(_value_set(list(operand), type_))
            elif op == "not_in":
                e = ~f.isin(_value_set(list(operand), type_)) & f.is_valid()
            elif op == "is_null":
                e = f.is_null() if operand else f.is_valid()
            else:  # pragma: no cover - normalize() rejects anything else
                raise ValueError(op)
            expr = e if expr is None else (expr & e)
    return expr, rest


def columns_needed(where: Optional[Mapping[str, Any]]) -> List[str]:
    """Columns a filter reads, so a projection can include them."""
    return list(where) if where else []
