"""String based numeric conversion for the CCXT adapter.

CCXT returns floats. Every inbound number is converted through ``str`` so a
binary floating point value never seeds a ``Decimal``. Every outbound number is
formatted by CCXT's precision helpers, so the venue receives a string.
"""

from __future__ import annotations

from decimal import Decimal, InvalidOperation


def as_decimal(value: object, *, field: str) -> Decimal:
    """Convert *value* to a finite :class:`Decimal` without float arithmetic.

    Accepts strings, integers, floats, and Decimals. Floats are stringified
    first. Booleans, missing values, non numeric text, and infinities are
    rejected.
    """
    if isinstance(value, bool):
        raise ValueError(f"{field} must be numeric, not boolean")
    if isinstance(value, Decimal):
        candidate = value
    elif isinstance(value, (int, float, str)):
        text = str(value).strip()
        try:
            candidate = Decimal(text)
        except InvalidOperation as exc:
            raise ValueError(f"{field} is not numeric: {value!r}") from exc
    else:
        raise ValueError(f"{field} is missing or not numeric: {value!r}")
    if not candidate.is_finite():
        raise ValueError(f"{field} must be finite: {value!r}")
    return candidate


def decimal_places(value: Decimal) -> int:
    """Return the number of decimal places a step needs.

    ``Decimal("0.100")`` and ``Decimal("0.1")`` both need one; trailing zeros
    are not significant for a venue step.
    """
    value_tuple = value.as_tuple()
    exponent = value_tuple.exponent
    if not isinstance(exponent, int):
        return 0
    trailing_zeros = 0
    for digit in reversed(value_tuple.digits):
        if digit != 0:
            break
        trailing_zeros += 1
    return max(0, -(exponent + trailing_zeros))
