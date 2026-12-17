"""Las 4 variables **Datapull TL de Accionistas**, separadas de SAS.

NIVEL DE AGREGACIÓN
-------------------
Estas agregaciones son siempre a nivel ``id_ref,id_seq``, nunca sólo a nivel
``id_ref``. Si ``app_id`` o ``id_ref`` trae ``<id_ref>_<id_seq>``, primero debe
separarse y normalizarse con ``accionistas_participacion.py``; la ponderación
posterior por participación es otra capa y no cambia estas funciones.

CONTRATO COMÚN
--------------
Entrada: ``rows`` es ``List[Dict[str, Any]]`` con todos los créditos TL de una
sola solicitud ``id_ref,id_seq``. ``id_ref`` es texto cuyo prefijo ``yyyyMMdd``
indica la fecha de llamada. Toda la transformación usa una única tabla: no hay
``rows_2``, joins externos, Spark ni acceso a archivos.

Los saldos requieren ``amt_morosity``. Los historiales requieren ``vintage``,
``mis_date``, ``dt_rcnt_pymt_hist``, ``pymts_hist``, ``id_con``, ``typ_cr`` y
``nm_grntor``. Se aceptan números o cadenas, fechas ISO/compatibles y nombres de
columnas en cualquier capitalización; los textos se recortan y pasan a
mayúsculas.

Salida: cada ``calculate_*`` devuelve un ``float`` agregado por solicitud. Con
``preserve_original_null_join_bug=True`` (valor por defecto), una rama producto o
total sin ninguna fila para la solicitud devuelve ``math.nan``, que la API debe
serializar como ``null``. Esto reproduce un **bug del Datapull TL original**:
ejecuta ``fillna(-3)`` antes del ``left join`` y no rellena los nulos creados por
ese join. Si la fila agregada sí existe pero falta una categoría o un valor, la
salida sigue siendo ``-3.0``. El parámetro en ``False`` desactiva la emulación del
bug y recupera ``-3.0`` también cuando no existe la fila.

``total_rchp_2m`` se trunca hacia cero a tres decimales, como en la salida final
``final_output_truncate``. El código es una guía para API, no una certificación
productiva.
"""

from __future__ import annotations

import math
from typing import List

from .common import Row
from .datapull_tl_common import (
    NO_HISTORY_VALUE,
    PaymentContext,
    full_weighted,
    max_streak,
    prepare_application_rows,
    prepare_datapull,
    product_aggregate,
    spark_sum,
)


def _sdo_moroso_cliente(rows: List[Row]) -> float:
    return spark_sum(rows, "amt_morosity")


def _join_missing_value(
    source_row_exists: bool, preserve_original_null_join_bug: bool
) -> float:
    """Reproduce, si se solicita, el nulo que el bug original deja tras el join."""
    if preserve_original_null_join_bug and not source_row_exists:
        return math.nan
    return NO_HISTORY_VALUE


def _total_mx_streak_2m(
    context: PaymentContext, preserve_original_null_join_bug: bool
) -> float:
    value = max_streak(context.full_vector, 2)
    if value is None:
        return _join_missing_value(
            context.full_row_exists, preserve_original_null_join_bug
        )
    return value


def _personal_min_view(
    context: PaymentContext, preserve_original_null_join_bug: bool
) -> float:
    value = product_aggregate(context, "personal", "view", "min")
    if value == NO_HISTORY_VALUE:
        return _join_missing_value(
            context.product_row_exists, preserve_original_null_join_bug
        )
    return value


def _total_rchp_2m(
    context: PaymentContext, preserve_original_null_join_bug: bool
) -> float:
    value = full_weighted(context, 2)
    if value == NO_HISTORY_VALUE:
        return _join_missing_value(
            context.full_row_exists, preserve_original_null_join_bug
        )
    # Equivale a df_truncate(..., ["total_rchp_2m"], 3): LongType trunca hacia cero.
    return math.trunc(value * 1000) / 1000.0


def calculate_total_mx_streak_2m(
    rows: List[Row], *, preserve_original_null_join_bug: bool = True
) -> float:
    """DATAPULL TL ACCIONISTAS: máximo de MOP 2 consecutivos sin normalizar.

    Entrada: historiales y fechas de corte/reporte de una solicitud.
    Salida: ``mx_streak_2m`` sobre ``full_vector``; no divide entre ``view``.
    Conserva la columna porque B1 confirmó ``include_num != 1`` al eliminar.
    Si no existe la fila total, devuelve ``math.nan`` por el bug original; con
    ``preserve_original_null_join_bug=False`` devuelve ``-3.0`` en ese caso.
    """
    _, context = prepare_datapull(rows)
    return _total_mx_streak_2m(context, preserve_original_null_join_bug)


def calculate_sdo_moroso_cliente(rows: List[Row]) -> float:
    """DATAPULL TL ACCIONISTAS: suma el saldo moroso total de la solicitud.

    Entrada: créditos con ``amt_morosity`` numérico o cadena numérica.
    Salida: ``SUM(amt_morosity)`` como float, sin filtro de otorgante ni joins.
    """
    return _sdo_moroso_cliente(prepare_application_rows(rows))


def calculate_personal_min_view(
    rows: List[Row], *, preserve_original_null_join_bug: bool = True
) -> float:
    """DATAPULL TL ACCIONISTAS: menor longitud de vista en créditos personales.

    Entrada: historiales, fechas y contratos ``id_con='PL'`` de una solicitud.
    Salida: ``MIN(view) WHERE Category='personal'`` antes del relleno de X y
    después de alinear; equivale a ``behavior`` + pivote. Si no existe ninguna
    fila producto, devuelve ``math.nan`` por el bug original; si la fila existe
    pero falta la categoría personal, devuelve ``-3.0``. El parámetro en ``False``
    desactiva la distinción anterior y siempre usa ``-3.0`` para la ausencia.
    """
    _, context = prepare_datapull(rows)
    return _personal_min_view(context, preserve_original_null_join_bug)


def calculate_total_rchp_2m(
    rows: List[Row], *, preserve_original_null_join_bug: bool = True
) -> float:
    """DATAPULL TL ACCIONISTAS: racha ponderada MOP 2 truncada a 3 decimales.

    Entrada: historiales y fechas de corte/reporte de una solicitud.
    Salida: pesos de la primera racha máxima de MOP 2 / suma de ``peso*MOP``;
    después reproduce ``df_truncate`` con ``(valor*1000).cast(LongType())/1000``,
    que trunca hacia cero y no redondea. No pasa por ``behavior``. Si no existe
    la fila total, devuelve ``math.nan`` por el bug original; si la fila existe
    pero el vector o denominador no es válido, devuelve ``-3.0``. El parámetro
    en ``False`` desactiva la emulación y usa ``-3.0`` en ambos casos.
    """
    _, context = prepare_datapull(rows)
    return _total_rchp_2m(context, preserve_original_null_join_bug)


def calculate_all(
    rows: List[Row], *, preserve_original_null_join_bug: bool = True
) -> dict[str, float]:
    """Entrada: créditos TL de una solicitud; salida: las 4 variables Datapull ACC.

    Prepara una sola vez deduplicación, historiales y vector consolidado. Las
    llaves del resultado son los nombres finales del catálogo Accionistas.
    ``preserve_original_null_join_bug=True`` reproduce los nulos posteriores al
    left join del Datapull TL original cuando producto/total no tienen una fila;
    ``False`` desactiva esa emulación y devuelve ``-3.0`` como anteriormente.
    """
    data, context = prepare_datapull(rows)
    return {
        "total_mx_streak_2m": _total_mx_streak_2m(
            context, preserve_original_null_join_bug
        ),
        "sdo_moroso_cliente": _sdo_moroso_cliente(data),
        "personal_min_view": _personal_min_view(
            context, preserve_original_null_join_bug
        ),
        "total_rchp_2m": _total_rchp_2m(
            context, preserve_original_null_join_bug
        ),
    }
