"""Par extraction utilities for Rholang protobuf values.

Provides type-safe extraction of values from Par protobuf messages
returned by exploratory deploys and data-at-name queries.

Example::

    results = client.exploratory_deploy('new x in { x!(42) }')
    value = par_as_int(results[0])  # 42
"""

from __future__ import annotations

from typing import Any, Dict, List

from .pb.RhoTypes_pb2 import Par


def par_as_string(par: Par) -> str:
    """Extract a Rholang string from a Par protobuf message."""
    for expr in par.exprs:
        if expr.HasField("g_string"):
            return expr.g_string
    raise ValueError(f"Expected a string-bearing Par, got {par}")


def par_as_int(par: Par) -> int:
    """Extract a Rholang Int or BigInt from a Par protobuf message."""
    for expr in par.exprs:
        if expr.HasField("g_int"):
            return int(expr.g_int)
        if expr.HasField("g_big_int"):
            return int.from_bytes(expr.g_big_int, "big", signed=True)
    raise ValueError(f"Expected an int-bearing Par, got {par}")


def par_as_bool(par: Par) -> bool:
    """Extract a Rholang boolean from a Par protobuf message."""
    for expr in par.exprs:
        if expr.HasField("g_bool"):
            return bool(expr.g_bool)
    raise ValueError(f"Expected a bool-bearing Par, got {par}")


def par_as_tuple(par: Par) -> List:
    """Extract the elements of a Rholang tuple from a Par.

    Returns a list of Par elements from the tuple body.
    """
    for expr in par.exprs:
        if expr.HasField("e_tuple_body"):
            return list(expr.e_tuple_body.ps)
    raise ValueError(f"Expected a tuple-bearing Par, got {par}")


def par_as_list(par: Par) -> List:
    """Extract elements from a Rholang list Par.

    Returns a list of Par elements.
    """
    for expr in par.exprs:
        if expr.HasField("e_list_body"):
            return list(expr.e_list_body.ps)
    raise ValueError(f"Expected a list-bearing Par, got {par}")


def par_as_map(par: Par) -> Dict[Any, Any]:
    """Extract a Rholang map from a Par protobuf message.

    Returns a Python dict with keys and values extracted via ``par_value``.
    """
    for expr in par.exprs:
        if expr.HasField("e_map_body"):
            result = {}
            for kv in expr.e_map_body.kvs:
                result[par_value(kv.key)] = par_value(kv.value)
            return result
    raise ValueError(f"Expected a map-bearing Par, got {par}")


def par_as_bytes(par: Par) -> bytes:
    """Extract a Rholang byte array from a Par protobuf message."""
    for expr in par.exprs:
        if expr.HasField("g_byte_array"):
            return expr.g_byte_array
    raise ValueError(f"Expected a byte-array-bearing Par, got {par}")


def par_as_uri(par: Par) -> str:
    """Extract a URI string from a Par protobuf message (``Expr.g_uri``)."""
    for expr in par.exprs:
        if expr.HasField("g_uri"):
            return expr.g_uri
    raise ValueError(f"Expected a URI-bearing Par, got {par}")


def par_value(par: Par) -> Any:
    """Extract the first available value from a Par, auto-detecting the type.

    Tries string, int, BigInt, bool, tuple, list, set, map, URI, byte array in
    order. Returns the first match, or ``None`` for ``Nil`` (the empty Par).
    Raises ValueError if no known type is found.
    """
    if par.ByteSize() == 0:
        return None
    for expr in par.exprs:
        if expr.HasField("g_string"):
            return expr.g_string
        if expr.HasField("g_int"):
            return int(expr.g_int)
        if expr.HasField("g_big_int"):
            return int.from_bytes(expr.g_big_int, "big", signed=True)
        if expr.HasField("g_bool"):
            return bool(expr.g_bool)
        if expr.HasField("e_tuple_body"):
            return [par_value(e) for e in expr.e_tuple_body.ps]
        if expr.HasField("e_list_body"):
            return [par_value(e) for e in expr.e_list_body.ps]
        if expr.HasField("e_set_body"):
            elems = [par_value(e) for e in expr.e_set_body.ps]
            try:
                return set(elems)
            except TypeError:  # unhashable (e.g. nested list/map) — keep as a list
                return elems
        if expr.HasField("e_map_body"):
            return {par_value(kv.key): par_value(kv.value) for kv in expr.e_map_body.kvs}
        if expr.HasField("g_uri"):
            return expr.g_uri
        if expr.HasField("g_byte_array"):
            return expr.g_byte_array.hex()
    raise ValueError(f"Cannot extract value from Par: {par}")
