"""Preparación por crédito de INT_IBC_TL_PYME, común a PFAEs y accionistas.

Entrada general: una lista de diccionarios TL de una misma solicitud y,
opcionalmente, otra lista con observaciones diarias USD/UDI. Salida general:
una lista de diccionarios enriquecidos, conservando una fila por crédito que
supera los filtros. No se hace aquí la agregación final por solicitud.
"""

from __future__ import annotations

import math
from collections import defaultdict
from typing import Any, Dict, Iterable, List, Optional

from .common import (
    LAMBDA, MISSING, Row, as_date, is_missing, month_start, months_between,
    normalise_rows, num, payment_history, ratio_100, s, sas_max, sas_mean, sas_sum,
)

MONETARY_FIELDS = (
    "amt_max_cr", "amt_cr_lmt", "amt_pymt", "amt_out_dt_remn",
    "amt_pymt_mn", "amt_curr_remn",
)


def exchange_rates(rows_2: Optional[Iterable[Row]]) -> Dict[Any, Dict[str, float]]:
    """Agrupa tipos diarios y devuelve promedios mensuales USD/UDI redondeados a 5.

    Entrada: filas con ``mes_actualizacion`` o ``fecha``, ``tipo_usd`` y
    ``tipo_udi``. Salida: ``{primer_dia_mes: {tipo_usd: float, tipo_udi: float}}``.
    Equivale al LEFT JOIN mensual posterior por DT_RPT; no exige llaves de solicitud.
    """
    grouped: Dict[Any, Dict[str, List[float]]] = defaultdict(lambda: defaultdict(list))
    for row in normalise_rows(rows_2 or []):
        month = month_start(row.get("mes_actualizacion") or row.get("fecha"))
        for currency in ("tipo_usd", "tipo_udi"):
            value = num(row.get(currency))
            if month and not is_missing(value):
                grouped[month][currency].append(value)
    return {
        month: {currency: round(sum(values) / len(values), 5)
                for currency, values in currencies.items()}
        for month, currencies in grouped.items()
    }


def _flags(row: Row) -> Dict[str, float]:
    typ_cr, id_con, grantor = s(row.get("typ_cr")), s(row.get("id_con")), s(row.get("nm_grntor"))
    rev = float(typ_cr == "R" or id_con == "CC")
    amx = float(grantor in {"CIA Q OTORGA", "CIA Q' OTORGA"} and typ_cr == "O")
    nom = float(id_con == "PN")
    hip = float(typ_cr == "M" or (typ_cr == "I" and id_con == "RE"))
    auto = float(
        ("BANAMEX" in grantor and id_con in {"AU", "LS", "RV", "AL"})
        or grantor == "AUTOMOTRIZ"
        or (grantor == "BANCO" and id_con in {"AU", "LS", "RV", "AL"})
    )
    tdc = float(
        ("BANAMEX" in grantor and typ_cr == "R" and id_con == "CC")
        or (typ_cr == "R" and id_con in {"CC", "CL"})
    )
    personal_codes = {"PL", "CL", "LR", "SE", "SG", "CS", "US", "RC", "PR", "PQ", "ST", "HI"}
    per = float(
        (typ_cr == "I" and "BANAMEX" in grantor and id_con in personal_codes)
        or (typ_cr == "R" and "BANAMEX" in grantor and id_con in personal_codes - {"ST"})
        or (typ_cr == "I" and grantor in {"FINANCIERA", "TIENDA COMERCIAL", "CIA Q OTORGA", "CIA Q' OTORGA"})
        or (typ_cr in {"I", "R"} and grantor == "BANCO" and id_con in personal_codes)
    )
    servicios = float(rev == 0 and (
        (typ_cr == "I" and id_con in {"EQ", "PS"})
        or (typ_cr == "I" and id_con in {"CL", "MI"} and grantor == "SERVICIOS")
        or (typ_cr == "R" and id_con in {"MI", "UK"} and grantor == "SERVICIOS")
        or (typ_cr == "R" and id_con == "CL" and grantor in {"SERVICIOS", "SERVICIO MEDICO", "SERVS. GRALES.", "COMUNICACIONES"})
        or (typ_cr == "O" and id_con in {"CL", "MI", "PL", "PS"} and grantor in {"COMUNICACIONES", "SERVICIOS"})
    ))
    otr = float(max(hip, auto, tdc, rev, per, nom, amx, servicios) == 0)
    crediticio = float(max(hip, auto, rev, per, nom, amx, tdc) == 1)
    amortizable = float(max(hip, auto, per, nom) == 1)
    revolvente = float(max(rev, amx, tdc) == 1)
    secure = "SEC" if max(hip, auto) == 1 else ("UNS" if crediticio == 1 else "OTH")
    banamex = float("BANAMEX" in grantor)
    return {
        "f_rev": rev, "f_amx": amx, "f_nom": nom, "f_hipo": hip,
        "f_auto": auto, "f_tdc": tdc, "f_per": per, "f_servicios": servicios,
        "f_otr": otr, "f_crediticio": crediticio, "f_amortizable": amortizable,
        "f_revolvente": revolvente, "secure": secure, "f_banamex": banamex,
        "ctradesec": f"S{secure}BMX{int(banamex)}",
        "ctradeamo": f"AMO{int(amortizable)}BMX{int(banamex)}",
        "ctradehip": f"HIP{int(hip)}BMX{int(banamex)}",
        "ctradecre": f"CRE{int(crediticio)}BMX{int(banamex)}",
        "ctradeper": f"PER{int(per)}BMX{int(banamex)}",
        "ctraderev": f"REV{int(rev)}BMX{int(banamex)}",
        "ctraderev2": f"RV2{int(revolvente)}BMX{int(banamex)}",
        "ctradeser": f"SER{int(servicios)}BMX{int(banamex)}",
    }


def _metrics(row: Row, model: str) -> Dict[str, float]:
    history = payment_history(row)
    unknown = {"M", ".", "", "D", "X", "U"} if model == "accionistas" else {"M", "-", "", "D", "X", "U"}
    atr: List[float] = []
    del_lw: List[float] = []
    del_ew: List[float] = []
    del_st: List[float] = []
    for index in range(24):
        char = history[index] if index < len(history) else ""
        # X representa meses anteriores al inicio del historial, no MOP cero.
        if char == "0":
            value = 0.0
        elif char.upper() in unknown:
            value = MISSING
        else:
            value = num(char)
        atr.append(value)
        del_lw.append(value / (index + 1) if not is_missing(value) else MISSING)
        del_ew.append(math.exp(-LAMBDA * index) * value if not is_missing(value) else MISSING)
        del_st.append(value)
    n_atr = [float(value > 1) if not is_missing(value) else 0.0 for value in atr]
    mop1 = [float(value == 1) if not is_missing(value) else 0.0 for value in atr]
    increments = 0
    for index in range(1, 24):
        if not is_missing(atr[index]) and atr[index] > 0 and not is_missing(atr[index - 1]):
            increments += int(atr[index - 1] > atr[index])
    result: Dict[str, float] = {}
    snapshots = (3, 6, 9, 12, 18, 24) if model == "accionistas" else (3, 6, 12, 18, 24)
    for window in snapshots:
        current_atr = atr[:window]
        positive_count = sum(value > 0 for value in current_atr if not is_missing(value))
        result[f"maxmop{window}m"] = sas_max(current_atr)
        result[f"noatr{window}m"] = sas_sum(n_atr[:window])
        result[f"noincatr{window}m"] = float(increments if window == 24 else sum(
            not is_missing(atr[i]) and atr[i] > 0 and not is_missing(atr[i - 1]) and atr[i - 1] > atr[i]
            for i in range(1, window)
        ))
        if model == "accionistas":
            population = sum(value >= 1 for value in current_atr if not is_missing(value))
            result[f"pctmop1_{window}m"] = (
                sas_sum(mop1[:window]) / population if population else MISSING
            )
            if positive_count:
                # SAS divide entre C = número de meses con MOP positivo, no entre
                # observaciones válidas ni entre el tamaño total de la ventana.
                result[f"mean_mop_{window}m"] = sas_sum(current_atr) / positive_count
                result[f"mean_del_lw_{window}m"] = sas_sum(del_lw[:window]) / positive_count
                result[f"mean_del_ew_{window}m"] = sas_sum(del_ew[:window]) / positive_count
                result[f"mean_del_st_{window}m"] = sas_sum(del_st[:window]) / positive_count
            else:
                for prefix in ("mean_mop", "mean_del_lw", "mean_del_ew", "mean_del_st"):
                    result[f"{prefix}_{window}m"] = MISSING
            result[f"max_del_lw_{window}m"] = sas_max(del_lw[:window])
            result[f"max_del_ew_{window}m"] = sas_max(del_ew[:window])
            result[f"max_del_st_{window}m"] = sas_max(del_st[:window])
        elif window in (12, 18, 24) and positive_count:
            if window == 12:
                result["mean_del_lw_12m"] = sas_sum(del_lw[:12]) / positive_count
            else:
                result[f"mean_del_ew_{window}m"] = sas_sum(del_ew[:window]) / positive_count
    if model == "pfaes":
        if (is_missing(result.get("noatr6m")) or is_missing(result.get("noatr18m"))) and not is_missing(result.get("noatr3m")):
            result["noatr6m"] = result["noatr3m"]
    else:
        if (is_missing(result.get("maxmop6m")) or is_missing(result.get("maxmop18m"))) and not is_missing(result.get("maxmop3m")):
            for window in (6, 9, 12, 18, 24):
                result[f"maxmop{window}m"] = result["maxmop3m"]
        for prefix in ("mean_mop", "noatr"):
            first = result.get(f"{prefix}_3m" if prefix == "mean_mop" else "noatr3m")
            second = result.get(f"{prefix}_6m" if prefix == "mean_mop" else "noatr6m")
            third = result.get(f"{prefix}_18m" if prefix == "mean_mop" else "noatr18m")
            if (is_missing(second) or is_missing(third)) and not is_missing(first):
                for window in (6, 9, 12, 18, 24):
                    key = f"{prefix}_{window}m" if prefix == "mean_mop" else f"noatr{window}m"
                    result[key] = first
    return result


def prepare_tl_rows(rows: Iterable[Row], rows_2: Optional[Iterable[Row]] = None,
                    model: str = "pfaes") -> List[Row]:
    """Filtra y enriquece créditos TL; devuelve una fila por crédito conservado.

    Entrada ``rows``: diccionarios de una solicitud con llaves ``id_ref`` e
    ``id_seq``/``id_seq_hist``, ``mis_date``, ``typ``, ``typ_cr``, ``id_con``,
    ``nm_grntor``, ``ID_OBSVN`` (normalizado a minúsculas), ``dt_open``,
    ``dt_canc``, ``dt_rpt``, ``id_ccy``, ``pymts_hist``,
    ``ind_curr_mop`` y los seis campos de ``MONETARY_FIELDS``. ``rows_2`` contiene
    tipos de cambio diarios; ``model`` debe ser ``pfaes`` o ``accionistas``.

    Salida: copias enriquecidas con importes en MXN, banderas de producto,
    apertura, antigüedad, utilización y métricas MOP por ventana. PFAEs exige
    ``typ`` 0/1; ambos modelos excluyen observaciones y cancelaciones inválidas.
    No agrega por solicitud. Acepta filas ya preparadas para el mismo modelo.
    """
    if model not in {"pfaes", "accionistas"}:
        raise ValueError("model debe ser 'pfaes' o 'accionistas'")
    rates = exchange_rates(rows_2)
    prepared: List[Row] = []
    for original in normalise_rows(rows):
        if original.get("_tl_prepared") and original.get("_model") == model:
            prepared.append(original)
            continue
        if not s(original.get("id_ref")):
            continue
        if model == "pfaes" and s(original.get("typ")) not in {"0", "1"}:
            continue
        cancellation, opening = as_date(original.get("dt_canc")), as_date(original.get("dt_open"))
        if s(original.get("id_obs" + "vn")) in {"AD", "SC", "FN", "LS"}:
            continue
        if s(original.get("id_obs vn")):
            continue
        if cancellation and opening and cancellation < opening:
            continue
        row = dict(original)
        row["_tl_prepared"], row["_model"] = True, model
        currency = s(row.get("id_ccy"))
        rate = rates.get(month_start(row.get("dt_rpt")), {})
        # JOIN mensual por DT_RPT: solo US y UD se convierten; MX conserva importes.
        multiplier = rate.get("tipo_usd") if currency == "US" else rate.get("tipo_udi") if currency == "UD" else 1.0
        for field in MONETARY_FIELDS:
            value = num(row.get(field))
            row[field] = value * multiplier if not is_missing(value) and multiplier is not None else MISSING
        current = num(row.get("amt_curr_remn"), 0.0)
        max_credit = num(row.get("amt_max_cr"), 0.0)
        limit = num(row.get("amt_cr_lmt"), 0.0)
        overdue = num(row.get("amt_out_dt_remn"), 0.0)
        row["abierta"] = float(cancellation is None)
        row["meses_reporte"] = months_between(row.get("dt_rpt"), row.get("mis_date"))
        row["maxlinea"] = max(max_credit, limit)
        row["maxsdo"] = max(current, overdue)
        row["f_sdoven"] = float(overdue > 0)
        row["maxsdoven"] = row["maxsdo"] if overdue > 0 and overdue > current else overdue
        if row["maxlinea"] <= 1 and row["maxsdo"] > 1:
            row["maxlinea"] = row["maxsdo"]
        row["utilizacion"] = ratio_100(row["maxsdo"], row["maxlinea"]) if row["maxlinea"] != 0 else MISSING
        mop_text = s(row.get("ind_curr_mop")).replace("U", "").replace("R", "")
        row["ind_curr_mop_num"] = num(mop_text)
        row.update(_flags(row))
        row.update(_metrics(row, model))
        if model == "accionistas":
            row["meses_apert"] = months_between(opening, row.get("mis_date"), continuous=True)
            for window in (6, 9, 12):
                months = row["meses_apert"]
                row[f"id_abiertas_{window}m"] = float(months is not None and 0 < months <= window)
        prepared.append(row)
    return prepared


def total(rows: List[Row], field: str, condition=lambda row: True, else_missing: bool = False) -> float:
    """Entrada: filas preparadas, campo y condición; salida: SUM estilo SAS.

    Con ``else_missing=True``, las filas que no cumplen aportan faltante en vez
    de cero, reproduciendo CASE WHEN ... THEN campo ELSE . END.
    """
    values = [num(row.get(field)) if condition(row) else (MISSING if else_missing else 0.0) for row in rows]
    return sas_sum(values)


def average(rows: List[Row], field: str, condition=lambda row: True) -> float:
    """Entrada: filas preparadas, campo y condición; salida: MEAN sin faltantes."""
    return sas_mean(num(row.get(field)) for row in rows if condition(row))


def maximum(rows: List[Row], field: str, condition=lambda row: True) -> float:
    """Entrada: filas preparadas, campo y condición; salida: MAX sin faltantes."""
    return sas_max(num(row.get(field)) for row in rows if condition(row))
