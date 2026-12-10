"""Traducción de las 26 variables SAS de DnB para una solicitud online.

CONTRATO COMÚN
--------------
Entrada: ``rows`` es una lista de diccionarios, uno por crédito DnB de la misma
solicitud. Cada fila debe llevar ``id_ref`` (prefijo YYYYMMDD de consulta) y
``id_seq`` (o ``id_seq_hist``), además de los campos descritos en
``prepare_dnb_rows``. Proviene de una sola tabla equivalente a
``INT_IBC_CR_PYME_TXN_D``. Se aceptan números o cadenas numéricas y nombres de
columnas en cualquier capitalización. Las funciones individuales admiten filas
crudas o ya preparadas por ``prepare_dnb_rows``.

Salida: cada ``calculate_*`` devuelve un ``float`` para la solicitud completa,
no un valor por crédito. ``math.nan`` representa un faltante de SAS y debe
serializarse como ``null`` en JSON estricto. Los ratios con denominador cero o
faltante devuelven ``-99999``, según la imputación indicada en ``respuestas.txt``.
Las funciones no escriben archivos ni consultan bases de datos.

Las reglas provienen de ``03_bureau_prep_dnd.sas`` y ``04_dnb_vars.sas``. Los
ratios son ratios de sumas truncados a cuatro decimales y usan ``INIT_BAL`` como
denominador revolvente, tal como aparece en el SAS.
"""

from __future__ import annotations

import math
from typing import List

from .common import (
    MISSING, Row, is_missing, months_between, normalise_rows, num,
    payment_history, s, sas_max, sas_mean, sas_sum,
)


def prepare_dnb_rows(rows: List[Row]) -> List[Row]:
    """Prepara créditos DnB y devuelve una fila enriquecida por crédito válido.

    Entrada: ``rows`` de una misma solicitud con ``id_ref``, ``id_seq`` (o
    ``id_seq_hist``), ``mis_date``, ``dt_open``, ``dt_clo``, ``dt_upd``, ``hist``,
    ``curr``, ``days_29``, ``days_59``, ``days_89``, ``days_119``, ``days_179``,
    ``more_180_days``, ``term``, ``grntor_typ``, ``cr_typ`` e ``init_bal``. Los
    importes de buckets ausentes se tratan como cero; una fecha de cierre vacía
    significa cuenta abierta. ``init_bal`` viene directamente del layout DnB;
    ``cr_lim`` puede existir en la fuente, pero no interviene en estas variables.
    Los nombres pueden venir en mayúsculas. Se aceptan también filas con
    ``_dnb_prepared=True``.

    Salida: copias de las filas que tienen ``id_ref``, con apertura, antigüedad,
    saldos, otorgante, tipo de crédito y ventanas MOP/NOATR calculadas. No agrega
    por solicitud.
    """
    prepared = []
    for original in normalise_rows(rows):
        if original.get("_dnb_prepared"):
            prepared.append(original)
            continue
        if not s(original.get("id_ref")):
            continue
        row = dict(original)
        row["pymts_hist"] = row.get("hist")
        row["_dnb_prepared"] = True
        row["dt_apert"] = row.get("dt_open")
        row["dt_cierre"] = row.get("dt_clo")
        row["dt_rpt"] = row.get("dt_upd")
        row["abierta"] = float(not s(row.get("dt_clo")))
        row["meses_apert"] = months_between(row.get("dt_apert"), row.get("mis_date"), continuous=True)
        row["meses_reporte"] = months_between(row.get("dt_rpt"), row.get("mis_date"))
        months = row["meses_apert"]
        for window in (12, 18):
            row[f"id_abiertas_{window}m"] = float(months is not None and 0 < months <= window)
        overdue = sum(num(row.get(field), 0.0) for field in ("days_29", "days_59", "days_89", "days_119", "days_179", "more_180_days"))
        # SUM con COALESCE(...,0) en SAS: buckets vacíos no vuelven faltante el saldo.
        row["saldo_ven"] = overdue
        row["saldo_total"] = num(row.get("curr"), 0.0) + overdue
        row["flag_lp"] = float(num(row.get("term"), 0.0) > 365)
        grantor = s(row.get("grntor_typ"))
        if grantor == "BANAMEX":
            row["otorgante"] = "BNX"
        elif grantor in {"BANCO", "SIC TUM BANCO", "SIC CC BANCO"}:
            row["otorgante"] = "BCO"
        elif grantor in {"SIC CC FINANCIERA", "SIC CC MICROFINANCIERA", "OTRAS FINANCIERAS", "SIC TUM FINANCIERA", "SIC CC OTRAS FINANCIERAS"}:
            row["otorgante"] = "FINAN"
        else:
            row["otorgante"] = ""
        row["cred_revol"] = float(num(row.get("cr_typ")) in {6280, 1380, 2303, 6105, 6250})
        row["cred_simp"] = float(num(row.get("cr_typ")) in {1300, 1303, 1304, 1305, 1308, 1317, 1320, 1321, 1322, 1323, 1324, 1350, 3231, 6260, 6270})
        history = payment_history(row)
        atr = []
        for index in range(24):
            char = history[index] if index < len(history) else ""
            value = 0.0 if char == "0" else MISSING if char.upper() in {"M", "-", "", "D", "X", "U"} else num(char)
            atr.append(value)
        n_atr = [float(value > 1) if not is_missing(value) else 0.0 for value in atr]
        for window in (3, 6, 9, 12, 18):
            row[f"maxmop{window}m"] = sas_max(atr[:window])
        for window in (3, 6, 18):
            row[f"noatr{window}m"] = sas_sum(n_atr[:window])
        if (is_missing(row["maxmop6m"]) or is_missing(row["maxmop18m"])) and not is_missing(row["maxmop3m"]):
            for window in (6, 9, 12):
                row[f"maxmop{window}m"] = row["maxmop3m"]
        if (is_missing(row["noatr6m"]) or is_missing(row["noatr18m"])) and not is_missing(row["noatr3m"]):
            row["noatr6m"] = row["noatr3m"]
        row["init_bal"] = num(row.get("init_bal"))
        prepared.append(row)
    return prepared


def _sum(rows: List[Row], field: str, condition=lambda row: True,
         population=lambda row: True) -> float:
    """Replica SUM(CASE...): los ELSE 0 cuentan dentro de la población SQL."""
    data = [row for row in prepare_dnb_rows(rows) if population(row)]
    return sas_sum(num(row.get(field)) if condition(row) else 0.0 for row in data)


def _mean(rows: List[Row], field: str, condition=lambda row: True) -> float:
    return sas_mean(num(row.get(field)) for row in prepare_dnb_rows(rows) if condition(row))


def _max(rows: List[Row], field: str, condition=lambda row: True) -> float:
    return sas_max(num(row.get(field)) for row in prepare_dnb_rows(rows) if condition(row))


def _ratio(numerator: float, denominator: float) -> float:
    """Trunca como INT de SAS; aplica la imputación -99999 de respuestas.txt."""
    if is_missing(denominator) or denominator == 0:
        return -99999.0
    if is_missing(numerator):
        return MISSING
    return math.trunc(numerator / denominator * 10000) / 10000.0


def _utilisation(rows: List[Row], condition, population=lambda row: True) -> float:
    """Calcula SUM(saldo_total)/SUM(init_bal) dentro del universo del SQL."""
    data = [row for row in prepare_dnb_rows(rows) if population(row)]
    if not data:
        return MISSING
    numerator = sas_sum(num(row.get("saldo_total")) if condition(row) else 0.0 for row in data)
    denominator = sas_sum(num(row.get("init_bal")) if condition(row) else 0.0 for row in data)
    return _ratio(numerator, denominator)


def calculate_pct_totsdo_ven_a(rows: List[Row]) -> float:
    """Entrada: créditos DnB de una solicitud; salida: proporción vencida en abiertos.

    Equivalente SQL: SUM(saldo_ven) / SUM(saldo_total) WHERE abierta = 1.
    Es ratio de sumas, no promedio de ratios; no usa los códigos de ratio_100.
    """
    data = prepare_dnb_rows(rows)
    if not data:
        return MISSING
    numerator = sas_sum(r["saldo_ven"] if r["abierta"] == 1 else 0.0 for r in data)
    denominator = sas_sum(r["saldo_total"] if r["abierta"] == 1 else 0.0 for r in data)
    return _ratio(numerator, denominator)


def calculate_sdo_revol_bmx_a(rows: List[Row]) -> float:
    """Entrada: créditos DnB; salida: saldo total revolvente Banamex abierto.

    Equivalente SQL: SUM(saldo_total) WHERE abierta AND cred_revol AND otorgante='BNX'.
    """
    return _sum(
        rows, "saldo_total", lambda r: r["abierta"] == 1 and r["cred_revol"] == 1,
        population=lambda r: r["otorgante"] == "BNX",
    )


def calculate_meanmaxmop9m_t(rows: List[Row]) -> float:
    """Entrada: créditos DnB; salida: media del MOP máximo a 9 meses.

    Equivalente SQL: MEAN(maxmop9m) sobre todos los créditos, ignorando faltantes.
    """
    return _mean(rows, "maxmop9m")


def calculate_cuentas_lp_c(rows: List[Row]) -> float:
    """Entrada: créditos DnB; salida: número de cuentas cerradas de largo plazo.

    Equivalente SQL: COUNT(*) WHERE term > 365 AND abierta = 0.
    """
    return _sum(rows, "flag_lp", lambda r: r["abierta"] == 0)


def calculate_sdo_amort_bmx_a(rows: List[Row]) -> float:
    """Entrada: créditos DnB; salida: saldo simple/amortizable Banamex abierto.

    Equivalente SQL: SUM(saldo_total) WHERE abierta AND cred_simp AND otorgante='BNX'.
    """
    return _sum(
        rows, "saldo_total", lambda r: r["abierta"] == 1 and r["cred_simp"] == 1,
        population=lambda r: r["otorgante"] == "BNX",
    )


def calculate_meanmaxmop6m_t(rows: List[Row]) -> float:
    """Entrada: créditos DnB; salida: MEAN(maxmop6m) de todos los créditos."""
    return _mean(rows, "maxmop6m")


def calculate_meanmaxmop3m_a(rows: List[Row]) -> float:
    """Entrada: créditos DnB; salida: MEAN(maxmop3m) WHERE abierta = 1."""
    return _mean(rows, "maxmop3m", lambda r: r["abierta"] == 1)


def calculate_meanmaxmop3m_t(rows: List[Row]) -> float:
    """Entrada: créditos DnB; salida: MEAN(maxmop3m) de todos los créditos."""
    return _mean(rows, "maxmop3m")


def calculate_tctasabiertasu18m(rows: List[Row]) -> float:
    """Entrada: créditos DnB; salida: total de aperturas de hasta 18 meses.

    Equivalente SQL: SUM(id_abiertas_18m); exige 0 < meses_apert <= 18.
    """
    return _sum(rows, "id_abiertas_18m")


def calculate_pct_util_rev_a(rows: List[Row]) -> float:
    """Entrada: créditos DnB; salida: utilización revolvente de cuentas abiertas.

    Equivalente SQL: SUM(saldo_total) / SUM(init_bal) WHERE abierta AND cred_revol.
    Es ratio de sumas truncado a cuatro decimales; no es una media de ratios.
    """
    return _utilisation(rows, lambda r: r["abierta"] == 1 and r["cred_revol"] == 1)


def calculate_maxmaxmop9m_bco(rows: List[Row]) -> float:
    """Entrada: créditos DnB; salida: MAX(maxmop9m) de otorgantes bancarios."""
    return _max(rows, "maxmop9m", lambda r: r["otorgante"] == "BCO")


def calculate_pct_util_rev_bco_a(rows: List[Row]) -> float:
    """Entrada: créditos DnB; salida: utilización revolvente bancaria abierta.

    Equivalente SQL: SUM(saldo_total) / SUM(init_bal) de abiertos revolventes BCO.
    """
    return _utilisation(
        rows, lambda r: r["abierta"] == 1 and r["cred_revol"] == 1,
        population=lambda r: r["otorgante"] == "BCO",
    )


def calculate_meanmaxmop12m_t(rows: List[Row]) -> float:
    """Entrada: créditos DnB; salida: MEAN(maxmop12m) de todos los créditos."""
    return _mean(rows, "maxmop12m")


def calculate_maxmaxmop12m_bco(rows: List[Row]) -> float:
    """Entrada: créditos DnB; salida: MAX(maxmop12m) de otorgantes BCO."""
    return _max(rows, "maxmop12m", lambda r: r["otorgante"] == "BCO")


def calculate_init_bal_revol_finan_a(rows: List[Row]) -> float:
    """Entrada: créditos DnB; salida: saldo inicial revolvente FINAN abierto.

    ``init_bal`` es una columna directa del layout de la consulta DnB.
    """
    return _sum(
        rows, "init_bal", lambda r: r["abierta"] == 1 and r["cred_revol"] == 1,
        population=lambda r: r["otorgante"] == "FINAN",
    )


def calculate_meanmaxmop9m_a(rows: List[Row]) -> float:
    """Entrada: créditos DnB; salida: MEAN(maxmop9m) WHERE abierta = 1."""
    return _mean(rows, "maxmop9m", lambda r: r["abierta"] == 1)


def calculate_tctasabiertasu12m(rows: List[Row]) -> float:
    """Entrada: créditos DnB; salida: total de aperturas con 0 < antigüedad <= 12 meses."""
    return _sum(rows, "id_abiertas_12m")


def calculate_maxnoatr6m_a(rows: List[Row]) -> float:
    """Entrada: créditos DnB; salida: MAX(noatr6m) de cuentas abiertas."""
    return _max(rows, "noatr6m", lambda r: r["abierta"] == 1)


def calculate_maxmaxmop6m_bco(rows: List[Row]) -> float:
    """Entrada: créditos DnB; salida: MAX(maxmop6m) de otorgantes BCO."""
    return _max(rows, "maxmop6m", lambda r: r["otorgante"] == "BCO")


def calculate_cuentas_lp_t(rows: List[Row]) -> float:
    """Entrada: créditos DnB; salida: COUNT(*) de cuentas con plazo mayor a 365 días."""
    return _sum(rows, "flag_lp")


def calculate_maxmesesapert_bco(rows: List[Row]) -> float:
    """Entrada: créditos DnB; salida: máxima antigüedad en meses de cuentas BCO."""
    return _max(rows, "meses_apert", lambda r: r["otorgante"] == "BCO")


def calculate_maxmesesapertura(rows: List[Row]) -> float:
    """Entrada: créditos DnB; salida: máxima antigüedad en meses de todas las cuentas."""
    return _max(rows, "meses_apert")


def calculate_sdo_ven_a(rows: List[Row]) -> float:
    """Entrada: créditos DnB; salida: SUM(saldo_ven) de cuentas abiertas."""
    return _sum(rows, "saldo_ven", lambda r: r["abierta"] == 1)


def calculate_init_bal_bmx_a(rows: List[Row]) -> float:
    """Entrada: créditos DnB; salida: SUM(init_bal) de cuentas Banamex abiertas.

    ``init_bal`` es una columna directa del layout de la consulta DnB.
    """
    return _sum(
        rows, "init_bal", lambda r: r["abierta"] == 1,
        population=lambda r: r["otorgante"] == "BNX",
    )


def calculate_sdo_total_bmx_a(rows: List[Row]) -> float:
    """Entrada: créditos DnB; salida: SUM(saldo_total) de cuentas Banamex abiertas."""
    return _sum(
        rows, "saldo_total", lambda r: r["abierta"] == 1,
        population=lambda r: r["otorgante"] == "BNX",
    )


def calculate_pct_util_rev_finan_a(rows: List[Row]) -> float:
    """Entrada: créditos DnB; salida: utilización revolvente FINAN abierta.

    Equivalente SQL: SUM(saldo_total) / SUM(init_bal) de abiertos revolventes FINAN.
    """
    return _utilisation(
        rows, lambda r: r["abierta"] == 1 and r["cred_revol"] == 1,
        population=lambda r: r["otorgante"] == "FINAN",
    )


def calculate_all(rows: List[Row]) -> dict[str, float]:
    """Entrada: créditos DnB crudos de una solicitud; salida: sus 26 variables.

    Devuelve ``{nombre_variable: float}``. Prepara una sola vez las filas; los
    faltantes se devuelven como ``math.nan`` y los ratios sin denominador válido
    como ``-99999``. Las agregaciones reproducen las macros de ``04_dnb_vars.sas``.
    """
    prepared = prepare_dnb_rows(rows)
    return {name: globals()[f"calculate_{name}"](prepared) for name in (
        "pct_totsdo_ven_a", "sdo_revol_bmx_a", "meanmaxmop9m_t", "cuentas_lp_c",
        "sdo_amort_bmx_a", "meanmaxmop6m_t", "meanmaxmop3m_a", "meanmaxmop3m_t",
        "tctasabiertasu18m", "pct_util_rev_a", "maxmaxmop9m_bco", "pct_util_rev_bco_a",
        "meanmaxmop12m_t", "maxmaxmop12m_bco", "init_bal_revol_finan_a", "meanmaxmop9m_a",
        "tctasabiertasu12m", "maxnoatr6m_a", "maxmaxmop6m_bco", "cuentas_lp_t",
        "maxmesesapert_bco", "maxmesesapertura", "sdo_ven_a", "init_bal_bmx_a",
        "sdo_total_bmx_a", "pct_util_rev_finan_a",
    )}
