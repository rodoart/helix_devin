"""Las 10 variables **Datapull TL de PFAEs**, separadas de las variables SAS.

CONTRATO COMÚN
--------------
Entrada: ``rows`` es ``List[Dict[str, Any]]`` con todos los créditos TL de una
misma solicitud ``id_ref,id_seq``. ``id_ref`` conserva como texto la fecha de
llamada en sus primeros ocho caracteres (``yyyyMMdd``). No se necesita
``rows_2``: todas las variables salen de una sola tabla y no hay joins externos.

Las agregaciones de saldos usan ``amt_out_dt_remn``, ``amt_morosity``,
``no_out_dt_pymts``, ``no_pymts`` y ``nm_grntor``. Las variables de historial
usan además ``vintage``, ``mis_date``, ``dt_rcnt_pymt_hist``, ``pymts_hist``,
``id_con`` y ``typ_cr``. Se aceptan números o cadenas y nombres de columnas en
cualquier capitalización; los textos se recortan y pasan a mayúsculas.

Salida: cada ``calculate_*`` devuelve un único ``float`` por solicitud. Una
categoría/historial ausente tras el join devuelve ``-3.0``; un ratio sin pagos
devuelve ``-1.0``; otros faltantes numéricos usan ``math.nan`` y deben pasar a
``null`` en JSON estricto. El código es explicativo, sin Spark ni efectos
laterales; no constituye validación contra una salida productiva.
"""

from __future__ import annotations

import math
from typing import List

from .common import Row
from .datapull_tl_common import (
    NO_HISTORY_VALUE,
    PaymentContext,
    banamex_predicate,
    full_ratio,
    max_mop,
    no_banamex_predicate,
    prepare_application_rows,
    prepare_datapull,
    product_aggregate,
    spark_sum,
)


def _sdo_venc_cliente(rows: List[Row]) -> float:
    return spark_sum(rows, "amt_out_dt_remn")


def _sdo_moroso_banamex(rows: List[Row]) -> float:
    return spark_sum(rows, "amt_morosity", banamex_predicate)


def _pct_outp_no_banamex(rows: List[Row]) -> float:
    numerator = spark_sum(rows, "no_out_dt_pymts", no_banamex_predicate)
    denominator = spark_sum(rows, "no_pymts", no_banamex_predicate)
    return numerator / denominator if denominator > 0 else -1.0


def _total_max_mop(context: PaymentContext) -> float:
    value = max_mop(context.full_vector)
    return NO_HISTORY_VALUE if math.isnan(value) else value


def calculate_sdo_venc_cliente(rows: List[Row]) -> float:
    """DATAPULL TL PFAEs: suma el saldo vencido de todos los créditos.

    Entrada: una solicitud con ``amt_out_dt_remn`` numérico por crédito.
    Salida: ``SUM(amt_out_dt_remn)`` como float, sin filtros ni joins externos.
    """
    return _sdo_venc_cliente(prepare_application_rows(rows))


def calculate_sdo_moroso_cliente_banamex(rows: List[Row]) -> float:
    """DATAPULL TL PFAEs: suma mora de otorgantes Banamex o Sofom.

    Entrada: ``amt_morosity`` y ``nm_grntor`` en los créditos de una solicitud.
    Salida: suma cuando el otorgante contiene ``BANAMEX`` OR ``SOFOM``; otras
    filas aportan cero y un otorgante nulo no satisface la condición.
    """
    return _sdo_moroso_banamex(prepare_application_rows(rows))


def calculate_pct_outp_cliente_no_banamex(rows: List[Row]) -> float:
    """DATAPULL TL PFAEs: proporción de pagos vencidos no Banamex.

    Entrada: ``no_out_dt_pymts``, ``no_pymts`` y ``nm_grntor`` de una solicitud.
    Salida: suma del primer campo / suma del segundo si denominador > 0; si no,
    ``-1.0``. Conserva el predicado original ``not BANAMEX OR not SOFOM``.
    """
    return _pct_outp_no_banamex(prepare_application_rows(rows))


def calculate_total_max_mop_full(rows: List[Row]) -> float:
    """DATAPULL TL PFAEs: máximo MOP del vector total consolidado.

    Entrada: historiales, fechas y llaves de una solicitud. El vector toma el
    máximo por posición entre créditos después de alinear y rellenar.
    Salida: máximo MOP según el diccionario Datapull; ``-3.0`` si no hay vector.
    """
    _, context = prepare_datapull(rows)
    return _total_max_mop(context)


def calculate_total_rmx_streak_4m(rows: List[Row]) -> float:
    """DATAPULL TL PFAEs: racha máxima de MOP 4 normalizada.

    Entrada: historiales y fechas de corte/reporte de una solicitud.
    Salida: máximo de cuatros consecutivos en ``full_vector / longitud(vector)``;
    no es el conteo total de cuatros. Devuelve ``-3.0`` sin historial.
    """
    _, context = prepare_datapull(rows)
    return full_ratio(context, 4)


def calculate_total_rmx_streak_7m(rows: List[Row]) -> float:
    """DATAPULL TL PFAEs: racha máxima de MOP 7 normalizada.

    Entrada: historiales y fechas de corte/reporte de una solicitud.
    Salida: máximo de sietes consecutivos dividido entre la longitud del vector
    total; devuelve ``-3.0`` cuando no existe ese vector.
    """
    _, context = prepare_datapull(rows)
    return full_ratio(context, 7)


def calculate_automovil_min_rchp_1m(rows: List[Row]) -> float:
    """DATAPULL TL PFAEs: mínimo de racha ponderada MOP 1 en automóvil.

    Entrada: historiales y campos ``id_con,typ_cr,nm_grntor`` de una solicitud.
    Salida: ``MIN(rchp_1m) WHERE Category='automovil'`` tras alinear/rellenar;
    equivale a ``behavior`` + pivote, sin tabla adicional. Ausencia: ``-3.0``.
    """
    _, context = prepare_datapull(rows)
    return product_aggregate(context, "automovil", "rchp_1m", "min")


def calculate_pfae_min_rchp_1m(rows: List[Row]) -> float:
    """DATAPULL TL PFAEs: mínimo de racha ponderada MOP 1 en categoría PFAE.

    Entrada: historiales y clasificación de contrato de una solicitud.
    Salida: mínimo de ``rchp_1m`` para los contratos PFAE definidos en el código;
    no usa una segunda tabla. Si la categoría no existe, devuelve ``-3.0``.
    """
    _, context = prepare_datapull(rows)
    return product_aggregate(context, "PFAE", "rchp_1m", "min")


def calculate_tdc_rev_max_rchp_2m(rows: List[Row]) -> float:
    """DATAPULL TL PFAEs: máximo de racha ponderada MOP 2 en TDC revolvente.

    Entrada: historiales y créditos ``CC/TE/SC`` con ``typ_cr='R'`` de una
    solicitud. Salida: ``MAX(rchp_2m)`` para ``tdc_rev``; ``-3.0`` si la
    categoría no tiene historiales válidos.
    """
    _, context = prepare_datapull(rows)
    return product_aggregate(context, "tdc_rev", "rchp_2m", "max")


def calculate_automovil_max_rch_1m_9c(rows: List[Row]) -> float:
    """DATAPULL TL PFAEs: inicio de una racha de nueve MOP 1 en automóvil.

    Entrada: historiales y clasificación de créditos de una solicitud.
    Salida: posición inicial 1-based de la primera racha de nueve unos, o cero
    si no existe; después toma el máximo por categoría. Ausencia: ``-3.0``.
    """
    _, context = prepare_datapull(rows)
    return product_aggregate(context, "automovil", "rch_1m_9c", "max")


def calculate_all(rows: List[Row]) -> dict[str, float]:
    """Entrada: créditos TL de una solicitud; salida: las 10 variables Datapull PFAEs.

    Prepara una sola vez el historial y las agregaciones. El diccionario conserva
    los nombres finales en minúsculas que espera el catálogo del modelo.
    """
    data, context = prepare_datapull(rows)
    return {
        "sdo_venc_cliente": _sdo_venc_cliente(data),
        "sdo_moroso_cliente_banamex": _sdo_moroso_banamex(data),
        "pct_outp_cliente_no_banamex": _pct_outp_no_banamex(data),
        "total_max_mop_full": _total_max_mop(context),
        "total_rmx_streak_4m": full_ratio(context, 4),
        "total_rmx_streak_7m": full_ratio(context, 7),
        "automovil_min_rchp_1m": product_aggregate(context, "automovil", "rchp_1m", "min"),
        "pfae_min_rchp_1m": product_aggregate(context, "PFAE", "rchp_1m", "min"),
        "tdc_rev_max_rchp_2m": product_aggregate(context, "tdc_rev", "rchp_2m", "max"),
        "automovil_max_rch_1m_9c": product_aggregate(context, "automovil", "rch_1m_9c", "max"),
    }

