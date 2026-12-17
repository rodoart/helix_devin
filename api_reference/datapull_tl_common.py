"""Transformaciones compartidas de las variables **Datapull TL**, no SAS.

Entrada: una lista de diccionarios con créditos de una sola solicitud. Las
funciones aceptan nombres de columnas en cualquier capitalización, números o
cadenas numéricas y fechas admitidas por ``common.as_date``. Se requieren
``id_ref``, ``id_seq``, ``vintage``, ``mis_date``, ``pymts_hist`` y
``dt_rcnt_pymt_hist`` para el historial; las categorías usan ``id_con``,
``typ_cr`` y ``nm_grntor``.

Salida: estructuras intermedias en memoria y valores ``float``. Los faltantes
del historial se representan con ``math.nan`` al calcular; una variable de
producto/total sin datos devuelve normalmente ``-3.0``. ACC puede emular el bug
del Datapull TL original que deja ``math.nan`` cuando no existe fila para el join.
No se leen archivos, no se usa Spark y no se modifican los diccionarios de entrada.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any, Callable, List, Optional

from .common import Row, as_date, check_one_application, months_between, normalise_rows, num

MOP_MAP = {"X": 0, "0": 0, "D": 0, "U": -1, "Y": 0, "R": 0}
NO_HISTORY_VALUE = -3.0
PFAE_CONTRACTS = {"CT", "CS", "HA", "PA", "PQ", "RF", "FI", "RC", "PR", "DE", "AG", "RD", "OA", "RN", "PG", "CE"}


@dataclass
class PaymentContext:
    """Salida intermedia: vector, métricas y existencia de filas antes del join."""

    full_vector: Optional[str]
    products: List[Row]
    product_row_exists: bool
    full_row_exists: bool


def _text(value: Any) -> Optional[str]:
    """Entrada: escalar o None; salida: texto normalizado conservando None."""
    return None if value is None else str(value).strip().upper()


def _mop_value(value: str) -> int:
    """Entrada: un carácter MOP; salida: entero según el diccionario Datapull."""
    if value in {"0", "1", "2", "3", "4", "5", "6", "7", "8", "9"}:
        return int(value)
    try:
        return MOP_MAP[value]
    except KeyError as error:
        raise ValueError(f"Código MOP no soportado por Datapull TL: {value!r}") from error


def prepare_application_rows(rows: List[Row]) -> List[Row]:
    """Entrada: créditos de una solicitud; salida: copias normalizadas/deduplicadas.

    Equivale a ``idref_unique``: dentro de cada ``id_ref,vintage`` conserva las
    filas cuyo ``mis_date`` y ``id_seq`` coinciden con ambos mínimos. No elimina
    los demás créditos de esa misma fila lógica ni hace joins con otras tablas.
    """
    data = normalise_rows(rows)
    check_one_application(data)
    groups: dict[tuple[str, str], List[Row]] = {}
    for row in data:
        vintage = as_date(row.get("vintage"))
        key = (str(row.get("id_ref") or ""), vintage.isoformat() if vintage else "")
        groups.setdefault(key, []).append(row)

    result = []
    for group in groups.values():
        dates = [as_date(row.get("mis_date")) for row in group]
        valid_dates = [value for value in dates if value is not None]
        min_date = min(valid_dates) if valid_dates else None
        min_id_seq = min(_text(row.get("id_seq")) or "" for row in group)
        for row, row_date in zip(group, dates):
            if min_date is not None and row_date == min_date and (_text(row.get("id_seq")) or "") == min_id_seq:
                result.append(row)
    return result


def _category(row: Row) -> str:
    """Entrada: crédito normalizado; salida: ``Category`` de ``category_intl``."""
    contract = _text(row.get("id_con")) or ""
    credit_type = _text(row.get("typ_cr")) or ""
    grantor = _text(row.get("nm_grntor")) or ""
    if contract in {"CC", "TE", "SC"} and credit_type == "R":
        return "tdc_rev"
    if contract in {"CC", "TE", "SC"} and credit_type == "O":
        return "tdc_sinlim"
    if contract in {"CC", "TE", "SC"}:
        return "tdc"
    if contract == "PN":
        return "nomina"
    if contract == "PL":
        return "personal"
    if contract in {"CL", "LR"} and grantor != "COMUNICACIONES":
        return "lineacred"
    if contract in {"AU", "AL"} or ("AUTOMOTRIZ" in grantor and contract in {"MI", "LS", "SE"}):
        return "automovil"
    if (
        contract in {"RE", "SM", "HI"}
        or ("HIPOTECA" in grantor and contract == "MI")
        or ("BIENES RAICES" in grantor and contract == "LS")
    ):
        return "bienes_raices"
    if contract in PFAE_CONTRACTS:
        return "PFAE"
    if "SERVICIOS" in grantor and contract in {"MI", "PS"}:
        return "servicios"
    if "COMUNICACIONES" in grantor and contract in {"MI", "CL"}:
        return "comunicaciones"
    if "MICROFINANCIERA" in grantor and contract == "MI":
        return "micofinanciera"
    if contract == "AF":
        return "aparatos_muebles"
    return "sin_categoria"


def _align_and_fill(row: Row) -> Row:
    """Entrada: crédito; salida: historial alineado/relleno, categoría y vista."""
    raw_value = row.get("pymts_hist")
    recent = as_date(row.get("dt_rcnt_pymt_hist"))
    vintage = as_date(row.get("vintage"))
    if raw_value is None or recent is None or vintage is None:
        aligned = None
    else:
        raw = str(raw_value)
        if not raw:
            aligned = None
        else:
            mobility = months_between(recent, vintage)
            if mobility is None:
                aligned = None
            elif mobility < 0:
                aligned = raw[-mobility:]
            else:
                aligned = "Y" * mobility + raw
            aligned = aligned.replace("-", "").replace(" ", "")

    if not aligned:
        filled = None
    elif aligned == "X" * len(aligned):
        filled = ""
    else:
        # Los X iniciales toman el primer código conocido; los demás repiten el anterior.
        first_known = next(char for char in aligned if char != "X")
        output = []
        for char in aligned:
            output.append(output[-1] if char == "X" and output else first_known if char == "X" else char)
        filled = "".join(output)

    return {
        "align_payment": aligned,
        "fill_payment": filled,
        "view": len(aligned) if aligned is not None else None,
        "category": _category(row),
    }


def _build_full_vector(aligned_rows: List[Row]) -> Optional[str]:
    """Entrada: historiales alineados; salida: máximo MOP por posición entre créditos."""
    views = [row["view"] for row in aligned_rows if row["view"] is not None]
    if not views:
        return None
    vector = []
    for position in range(max(views)):
        values = [
            _mop_value(row["fill_payment"][position])
            for row in aligned_rows
            if row["fill_payment"] and position < len(row["fill_payment"])
        ]
        if not values:
            break
        value = max(values)
        vector.append("U" if value == -1 else str(value))
    return "".join(vector) or None


def prepare_datapull(rows: List[Row]) -> tuple[List[Row], PaymentContext]:
    """Entrada: créditos de una solicitud; salida: filas deduplicadas y contexto MOP.

    No hay joins externos. ``products`` equivale a calcular las UDF por crédito;
    su agregación posterior corresponde a ``behavior GROUP BY id_ref,vintage,
    Category``. ``full_vector`` equivale al máximo por posición de ``pipe_full``.
    """
    data = prepare_application_rows(rows)
    aligned = []
    for row in data:
        payment = _align_and_fill(row)
        if payment["align_payment"]:
            aligned.append(payment)

    products = []
    for payment in aligned:
        history = payment["fill_payment"]
        if not history:
            continue
        products.append({
            "category": payment["category"],
            "view": float(payment["view"]),
            "rchp_1m": weighted_streak(history, 1),
            "rchp_2m": weighted_streak(history, 2),
            "rch_1m_9c": float(first_streak_position(history, 1, 9) or 0),
        })
    return data, PaymentContext(
        full_vector=_build_full_vector(aligned),
        products=products,
        product_row_exists=bool(products),
        full_row_exists=bool(aligned),
    )


def spark_sum(rows: List[Row], field: str,
              predicate: Optional[Callable[[Row], Optional[bool]]] = None) -> float:
    """Entrada: filas, campo y predicado opcional; salida: suma Spark como float.

    Sin predicado equivale a ``sum(col(field))``. Con predicado equivale a
    ``sum(when(predicate, col(field)).otherwise(0))``: nulos en el importe se
    ignoran y una condición falsa o nula aporta cero.
    """
    values = []
    for row in rows:
        condition = True if predicate is None else predicate(row)
        if condition is True:
            value = num(row.get(field))
            if not math.isnan(value):
                values.append(value)
        elif predicate is not None:
            values.append(0.0)
    return float(sum(values)) if values else math.nan


def banamex_predicate(row: Row) -> Optional[bool]:
    """Entrada: crédito; salida: contiene BANAMEX/SOFOM, o None si otorgante es nulo."""
    grantor = _text(row.get("nm_grntor"))
    return None if grantor is None else "BANAMEX" in grantor or "SOFOM" in grantor


def no_banamex_predicate(row: Row) -> Optional[bool]:
    """Entrada: crédito; salida: predicado OR literal usado por Datapull TL.

    No se corrige a una negación conjunta: debe conservarse para equivalencia.
    """
    grantor = _text(row.get("nm_grntor"))
    return None if grantor is None else "BANAMEX" not in grantor or "SOFOM" not in grantor


def max_streak(payment: Optional[str], mop: int) -> Optional[float]:
    """Entrada: historial y MOP; salida: máximo de repeticiones consecutivas."""
    if not payment:
        return None
    longest = current = 0
    for char in payment:
        current = current + 1 if _mop_value(char) == mop else 0
        longest = max(longest, current)
    return float(longest)


def max_mop(payment: Optional[str]) -> float:
    """Entrada: historial; salida: máximo MOP según ``MOP_MAP`` o NaN si está vacío."""
    if not payment:
        return math.nan
    return float(max(_mop_value(char) for char in payment))


def weighted_streak(payment: Optional[str], mop: int) -> Optional[float]:
    """Entrada: historial y MOP; salida: proporción ponderada de su mayor racha.

    Para posiciones iniciando en cero, ``peso=longitud-posición``. El numerador
    suma pesos de la primera racha máxima; el denominador suma ``peso*MOP`` de
    todas las posiciones. Un denominador cero devuelve None (luego ``-3``).
    """
    if not payment:
        return None
    length = len(payment)
    denominator = sum((length - position) * _mop_value(char) for position, char in enumerate(payment))
    longest = int(max_streak(payment, mop) or 0)
    start = payment.find(str(mop) * longest)
    numerator = sum(length - start - offset for offset in range(longest))
    return float(numerator) / float(denominator) if denominator != 0 else None


def first_streak_position(payment: Optional[str], mop: int, consecutive: int) -> Optional[int]:
    """Entrada: historial/MOP/tamaño; salida: posición 1-based de la primera racha o 0."""
    if not payment:
        return None
    longest = current = 0
    for char in payment:
        current = current + 1 if _mop_value(char) == mop else 0
        longest = max(longest, current)
    return payment.find(str(mop) * consecutive) + 1 if longest >= consecutive else 0


def product_aggregate(context: PaymentContext, category: str, field: str, operation: str) -> float:
    """Entrada: contexto/categoría/campo/min/max; salida: agregado o ``-3`` si falta.

    Equivale al ``min``/``max`` de ``behavior`` seguido del pivote y del
    ``fillna(-3)`` de la unión final. No requiere una tabla intermedia externa.
    """
    values = [
        row[field] for row in context.products
        if row["category"] == category and row[field] is not None and not math.isnan(row[field])
    ]
    if not values:
        return NO_HISTORY_VALUE
    if operation == "min":
        return float(min(values))
    if operation == "max":
        return float(max(values))
    raise ValueError("operation debe ser 'min' o 'max'")


def full_ratio(context: PaymentContext, mop: int) -> float:
    """Entrada: contexto y MOP; salida: mayor racha dividida entre la vista total."""
    if not context.full_vector:
        return NO_HISTORY_VALUE
    streak = max_streak(context.full_vector, mop)
    return streak / len(context.full_vector) if streak is not None else NO_HISTORY_VALUE


def full_weighted(context: PaymentContext, mop: int) -> float:
    """Entrada: contexto y MOP; salida: racha ponderada total o ``-3`` si falta."""
    value = weighted_streak(context.full_vector, mop)
    return NO_HISTORY_VALUE if value is None else float(value)
