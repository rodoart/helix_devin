"""Utilidades para reproducir conversiones y estadísticas de SAS.

Las entradas son valores escalares o listas de diccionarios de una solicitud;
las salidas estadísticas son ``float``. ``MISSING`` (``math.nan``) conserva el
faltante numérico de SAS y debe traducirse a ``null`` en JSON estricto.
"""

from __future__ import annotations

import math
from datetime import date, datetime
from typing import Any, Dict, Iterable, List, Optional

Row = Dict[str, Any]
MISSING = math.nan
LAMBDA = 0.05


def num(value: Any, default: float = MISSING) -> float:
    """Entrada: escalar numérico o texto; salida: float, o ``default`` si falta/es inválido."""
    if value is None or (isinstance(value, str) and not value.strip()):
        return default
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def s(value: Any) -> str:
    """Entrada: cualquier escalar; salida: texto sin espacios extremos y en mayúsculas."""
    return ("" if value is None else str(value)).strip().upper()


def is_missing(value: Any) -> bool:
    """Entrada: escalar; salida: True para NaN o None y False en otro caso."""
    try:
        return math.isnan(value)
    except (TypeError, ValueError):
        return value is None


def normalise_rows(rows: Iterable[Row]) -> List[Row]:
    """Entrada: diccionarios; salida: copias con nombres de columnas en minúsculas."""
    return [{str(key).lower(): value for key, value in row.items()} for row in rows]


def application_key(row: Row) -> tuple[str, str]:
    """Entrada: una fila; salida: tupla de texto (id_ref, id_seq_hist o id_seq)."""
    return s(row.get("id_ref")), s(row.get("id_seq_hist") or row.get("id_seq"))


def check_one_application(rows: List[Row]) -> None:
    """Entrada: filas normalizadas; salida: None; error si contienen varias solicitudes."""
    keys = {application_key(row) for row in rows if s(row.get("id_ref"))}
    if len(keys) > 1:
        raise ValueError(f"Se esperaba una sola solicitud y llegaron: {sorted(keys)}")


def as_date(value: Any) -> Optional[date]:
    """Entrada: fecha ISO/SAS/DDMMYYYY/YYYYMM; salida: date o None si no es válida."""
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, (int, float)):
        return date.fromordinal(date(1960, 1, 1).toordinal() + int(value))
    text = str(value).strip()
    for fmt in ("%Y-%m-%d", "%Y%m%d", "%d%m%Y", "%d/%m/%Y", "%Y%m"):
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            pass
    return None


def month_start(value: Any) -> Optional[date]:
    """Entrada: fecha admitida por as_date; salida: primer día del mes o None."""
    parsed = as_date(value)
    return parsed.replace(day=1) if parsed else None


def months_between(start: Any, end: Any, continuous: bool = False) -> Optional[int]:
    """Entrada: dos fechas; salida: INTCK MONTH en enteros, opcionalmente continuo ('C')."""
    first, last = as_date(start), as_date(end)
    if not first or not last:
        return None
    result = (last.year - first.year) * 12 + last.month - first.month
    if continuous and result > 0 and last.day < first.day:
        result -= 1
    elif continuous and result < 0 and last.day > first.day:
        result += 1
    return result


def reference_date(rows: List[Row]) -> Optional[date]:
    """Entrada: filas de solicitud; salida: fecha de consulta o None.

    Prioriza la mayor MIS_DATE/IQ_DATE; si falta, usa el prefijo YYYYMMDD de ID_REF.
    """
    dates = [as_date(row.get("mis_date") or row.get("iq_date")) for row in rows]
    dates = [value for value in dates if value]
    if dates:
        return max(dates)
    for row in rows:
        prefix = s(row.get("id_ref"))[:8]
        parsed = as_date(prefix)
        if parsed:
            return parsed
    return None


def payment_history(row: Row) -> str:
    """Entrada: fila con historial y antigüedad; salida: cadena MOP de 24 posiciones.

    Desplaza PYMTS_HIST con X según MESES_REPORTE, como REPEAT/SUBSTR en SAS.
    """
    raw = str(row.get("pymts_hist") or "")
    months = row.get("meses_reporte")
    if months is None:
        months = months_between(row.get("dt_rpt"), row.get("mis_date"))
    if months is None:
        return ""
    if months > 24:
        return "X" * 24
    if months == 0:
        return raw[:24]
    if months == 1:
        return ("X" + raw)[:24]
    if months > 1:
        prefix = "X" * min(int(months), 24)
        return (prefix + raw)[:24]
    return "X"


def sas_sum(values: Iterable[float]) -> float:
    """Entrada: valores numéricos; salida: suma ignorando faltantes, o NaN si no hay datos."""
    valid = [value for value in values if not is_missing(value)]
    return float(sum(valid)) if valid else MISSING


def sas_mean(values: Iterable[float]) -> float:
    """Entrada: valores numéricos; salida: media sin faltantes, o NaN si está vacía."""
    valid = [value for value in values if not is_missing(value)]
    return float(sum(valid) / len(valid)) if valid else MISSING


def sas_max(values: Iterable[float]) -> float:
    """Entrada: valores numéricos; salida: máximo sin faltantes, o NaN si está vacía."""
    valid = [value for value in values if not is_missing(value)]
    return float(max(valid)) if valid else MISSING


def ratio_100(numerator: float, denominator: float) -> float:
    """Entrada: numerador/denominador; salida: proporción truncada o código especial.

    Replica calc_ratio100e/SQLRatio. No multiplica por 100 en la salida normal:
    trunca numerator/denominator a dos decimales. Los siete códigos negativos
    distinguen faltantes y denominadores no positivos; no son errores de Python.
    """
    n_missing, d_missing = is_missing(numerator), is_missing(denominator)
    # Mantener el orden de SAS: los casos especiales se evalúan antes de dividir.
    if n_missing and d_missing:
        return -9999900.0
    if n_missing and denominator <= 0:
        return -9999901.0
    if n_missing and denominator > 0:
        return -9999902.0
    if numerator <= 0 and d_missing:
        return -9999910.0
    if numerator <= 0 and denominator <= 0:
        return -9999911.0
    if numerator > 0 and d_missing:
        return -9999920.0
    if numerator > 0 and denominator <= 0:
        return -9999921.0
    return math.trunc(numerator / denominator * 100) / 100.0


def ordinary_ratio(numerator: float, denominator: float) -> float:
    """Entrada: numerador/denominador; salida: división o NaN si falta o denominador=0.

    A diferencia de ratio_100, no trunca ni genera códigos negativos especiales.
    """
    if is_missing(numerator) or is_missing(denominator) or denominator == 0:
        return MISSING
    return numerator / denominator
