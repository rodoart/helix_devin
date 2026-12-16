"""Variables SAS del componente de accionistas (TL).

NIVEL DE AGREGACIÓN
-------------------
Estas agregaciones son siempre a nivel ``id_ref,id_seq``, nunca sólo a nivel
``id_ref``. La normalización de ``app_id`` y la consolidación posterior por
participación están en ``accionistas_participacion.py`` y son una capa distinta.

CONTRATO COMÚN
--------------
Entrada: ``rows`` es una lista de diccionarios de créditos TL de una misma
solicitud, identificada por ``id_ref`` (prefijo YYYYMMDD de consulta) e
``id_seq`` (o ``id_seq_hist``). Los campos y filtros se describen en
``prepare_tl_rows``. ``rows_2`` es una tabla opcional de observaciones diarias
de tipos de cambio con ``mes_actualizacion``/``fecha``, ``tipo_usd`` y
``tipo_udi``. Se aceptan números o cadenas numéricas y nombres de columnas en
cualquier capitalización. Las funciones individuales admiten filas crudas o ya
preparadas; en este último caso no vuelven a necesitar ``rows_2``.

Salida: cada ``calculate_*`` devuelve un ``float`` agregado para toda la
solicitud. ``math.nan`` representa un faltante SAS y debe serializarse como
``null`` en JSON estricto. Los ratios usan la escala 0–1, con truncamiento a
dos decimales, o códigos negativos especiales. Las funciones no modifican las
listas recibidas ni acceden a sistemas externos.
"""

from __future__ import annotations

from typing import List, Optional

from .common import Row, ratio_100
from .tl_common import average, maximum, prepare_tl_rows, total


def _rows(rows: List[Row], rows_2: Optional[List[Row]] = None) -> List[Row]:
    return prepare_tl_rows(rows, rows_2, model="accionistas")


def calculate_apctctas_uti80mas(rows: List[Row], rows_2: Optional[List[Row]] = None) -> float:
    """Entrada: créditos TL y tipos de cambio; salida: proporción con utilización >= 80%.

    SQLRatio(cuentas abiertas con utilizacion >= .8 / cuentas abiertas).
    """
    data = _rows(rows, rows_2)
    numerator = sum(r["abierta"] == 1 and r["utilizacion"] >= 0.8 for r in data)
    denominator = sum(r["abierta"] == 1 for r in data)
    return ratio_100(float(numerator), float(denominator))


def calculate_tctasabu12mtraamo0bmx0(rows: List[Row], rows_2: Optional[List[Row]] = None) -> float:
    """Entrada: créditos TL y tipos de cambio; salida: aperturas <= 12 meses AMO0BMX0."""
    return total(_rows(rows, rows_2), "id_abiertas_12m", lambda r: r["ctradeamo"] == "AMO0BMX0")


def calculate_asummxsdov_hip0(rows: List[Row], rows_2: Optional[List[Row]] = None) -> float:
    """Entrada: créditos TL y tipos de cambio; salida: SUM(maxsdo) vencido no hipotecario abierto."""
    return total(_rows(rows, rows_2), "maxsdo", lambda r: r["f_hipo"] == 0 and r["abierta"] == 1 and r["f_sdoven"] == 1)


def calculate_maxuti_trasunsbmx0(rows: List[Row], rows_2: Optional[List[Row]] = None) -> float:
    """Entrada: créditos TL y tipos de cambio; salida: MAX(utilizacion) de SUNSBMX0."""
    return maximum(_rows(rows, rows_2), "utilizacion", lambda r: r["ctradesec"] == "SUNSBMX0")


def calculate_ctsincat9m_trarev1bmx0_a(rows: List[Row], rows_2: Optional[List[Row]] = None) -> float:
    """Entrada: créditos TL y tipos de cambio; salida: abiertos REV1BMX0 con incrementos a 9 meses."""
    data = _rows(rows, rows_2)
    return float(sum(r["abierta"] == 1 and r.get("noincatr9m", 0) > 0 and r["ctraderev"] == "REV1BMX0" for r in data))


def calculate_ctas_mop_punt2mastraamo1bmx0(rows: List[Row], rows_2: Optional[List[Row]] = None) -> float:
    """Entrada: créditos TL y tipos de cambio; salida: cuentas AMO1BMX0 con MOP actual >= 2."""
    return float(sum(r["ind_curr_mop_num"] >= 2 and r["ctradeamo"] == "AMO1BMX0" for r in _rows(rows, rows_2)))


def calculate_apctsdovlin_traser0bmx0(rows: List[Row], rows_2: Optional[List[Row]] = None) -> float:
    """Entrada: créditos TL y tipos de cambio; salida: saldo vencido SER0BMX0/línea abierta."""
    data = _rows(rows, rows_2)
    numerator = total(data, "maxsdo", lambda r: r["ctradeser"] == "SER0BMX0" and r["abierta"] == 1 and r["f_sdoven"] == 1)
    denominator = total(data, "maxlinea", lambda r: r["abierta"] == 1)
    return ratio_100(numerator, denominator)


def calculate_pctctas_mopp2mascre1(rows: List[Row], rows_2: Optional[List[Row]] = None) -> float:
    """Entrada: créditos TL y tipos de cambio; salida: proporción crediticia con MOP >= 2."""
    data = _rows(rows, rows_2)
    numerator = sum(r["ind_curr_mop_num"] >= 2 and r["f_crediticio"] == 1 for r in data)
    denominator = sum(r["f_crediticio"] == 1 for r in data)
    return ratio_100(float(numerator), float(denominator))


def calculate_aprouti_trasunsbmx1(rows: List[Row], rows_2: Optional[List[Row]] = None) -> float:
    """Entrada: créditos TL y tipos de cambio; salida: utilización media abierta SUNSBMX1."""
    return average(_rows(rows, rows_2), "utilizacion", lambda r: r["ctradesec"] == "SUNSBMX1" and r["abierta"] == 1)


def calculate_tctasabu6mamo0(rows: List[Row], rows_2: Optional[List[Row]] = None) -> float:
    """Entrada: créditos TL y tipos de cambio; salida: aperturas <= 6 meses no amortizables."""
    return total(_rows(rows, rows_2), "id_abiertas_6m", lambda r: r["f_amortizable"] == 0)


def calculate_max_del_st_18m_tracre1bmx1(rows: List[Row], rows_2: Optional[List[Row]] = None) -> float:
    """Entrada: créditos TL y tipos de cambio; salida: MAX(del_st_18m) de CRE1BMX1."""
    return maximum(_rows(rows, rows_2), "max_del_st_18m", lambda r: r["ctradecre"] == "CRE1BMX1")


def calculate_prouti_hip0(rows: List[Row], rows_2: Optional[List[Row]] = None) -> float:
    """Entrada: créditos TL y tipos de cambio; salida: utilización media de no hipotecarios."""
    return average(_rows(rows, rows_2), "utilizacion", lambda r: r["f_hipo"] == 0)


def calculate_mean_del_st_12m_traser0bmx1(rows: List[Row], rows_2: Optional[List[Row]] = None) -> float:
    """Entrada: créditos TL y tipos de cambio; salida: media ST a 12 meses de SER0BMX1."""
    return average(_rows(rows, rows_2), "mean_del_st_12m", lambda r: r["ctradeser"] == "SER0BMX1")


def calculate_amaxuti_trasunsbmx0(rows: List[Row], rows_2: Optional[List[Row]] = None) -> float:
    """Entrada: créditos TL y tipos de cambio; salida: máxima utilización abierta SUNSBMX0."""
    return maximum(_rows(rows, rows_2), "utilizacion", lambda r: r["ctradesec"] == "SUNSBMX0" and r["abierta"] == 1)


def calculate_prolinea_per0(rows: List[Row], rows_2: Optional[List[Row]] = None) -> float:
    """Entrada: créditos TL y tipos de cambio; salida: línea media de no personales."""
    return average(_rows(rows, rows_2), "maxlinea", lambda r: r["f_per"] == 0)


def calculate_aprolinea_per0(rows: List[Row], rows_2: Optional[List[Row]] = None) -> float:
    """Entrada: créditos TL y tipos de cambio; salida: línea media abierta de no personales."""
    return average(_rows(rows, rows_2), "maxlinea", lambda r: r["f_per"] == 0 and r["abierta"] == 1)


def calculate_tctasabu9mper0(rows: List[Row], rows_2: Optional[List[Row]] = None) -> float:
    """Entrada: créditos TL y tipos de cambio; salida: aperturas <= 9 meses no personales."""
    return total(_rows(rows, rows_2), "id_abiertas_9m", lambda r: r["f_per"] == 0)


def calculate_pctctasven_u13_24m_t(rows: List[Row], rows_2: Optional[List[Row]] = None) -> float:
    """Entrada: créditos TL y tipos de cambio; salida: proporción vencida reportada 13–24 meses.

    SUPUESTO: SQL final no compartido; validar el significado de U13 y cortes.
    """
    data = _rows(rows, rows_2)
    selected = [r for r in data if r.get("meses_reporte") is not None and 13 <= r["meses_reporte"] <= 24]
    numerator = sum(r["maxsdoven"] > 0 for r in selected)
    return ratio_100(float(numerator), float(len(selected)))


def calculate_csumlinea_tracre0bmx0(rows: List[Row], rows_2: Optional[List[Row]] = None) -> float:
    """Entrada: créditos TL y tipos de cambio; salida: línea cerrada CRE0BMX0, con ELSE faltante."""
    return total(_rows(rows, rows_2), "maxlinea", lambda r: r["ctradecre"] == "CRE0BMX0" and r["abierta"] == 0, else_missing=True)


def calculate_mean_del_lw_18m_per0(rows: List[Row], rows_2: Optional[List[Row]] = None) -> float:
    """Entrada: créditos TL y tipos de cambio; salida: media LW a 18 meses de no personales."""
    return average(_rows(rows, rows_2), "mean_del_lw_18m", lambda r: r["f_per"] == 0)


def calculate_aprouti_traamo0bmx0(rows: List[Row], rows_2: Optional[List[Row]] = None) -> float:
    """Entrada: créditos TL y tipos de cambio; salida: utilización media abierta AMO0BMX0."""
    return average(_rows(rows, rows_2), "utilizacion", lambda r: r["ctradeamo"] == "AMO0BMX0" and r["abierta"] == 1)


def calculate_pctctas_pctmop1_6m_1006m(rows: List[Row], rows_2: Optional[List[Row]] = None) -> float:
    """Entrada: créditos TL y tipos de cambio; salida: proporción con 100% MOP1 a 6 meses.

    SUPUESTO: numerador con pctmop1_6m == 1; denominador con todas las cuentas.
    """
    data = _rows(rows, rows_2)
    numerator = sum(r.get("pctmop1_6m") == 1 for r in data)
    return ratio_100(float(numerator), float(len(data)))


def calculate_ctas_mop_punt8mastraamo0bmx0(rows: List[Row], rows_2: Optional[List[Row]] = None) -> float:
    """Entrada: créditos TL y tipos de cambio; salida: cuentas AMO0BMX0 con MOP actual >= 8."""
    return float(sum(r["ind_curr_mop_num"] >= 8 and r["ctradeamo"] == "AMO0BMX0" for r in _rows(rows, rows_2)))


def calculate_maxuti_trarv21bmx0(rows: List[Row], rows_2: Optional[List[Row]] = None) -> float:
    """Entrada: créditos TL y tipos de cambio; salida: MAX(utilizacion) de RV21BMX0."""
    return maximum(_rows(rows, rows_2), "utilizacion", lambda r: r["ctraderev2"] == "RV21BMX0")


def calculate_meannoatr12m_t(rows: List[Row], rows_2: Optional[List[Row]] = None) -> float:
    """Entrada: créditos TL y tipos de cambio; salida: MEAN(noatr12m) de todas las cuentas.

    SUPUESTO inferido por el sufijo _t; validar contra el SQL final.
    """
    return average(_rows(rows, rows_2), "noatr12m")


def calculate_max_del_ew_24m_traamo1bmx0(rows: List[Row], rows_2: Optional[List[Row]] = None) -> float:
    """Entrada: créditos TL y tipos de cambio; salida: MAX(del_ew_24m) de AMO1BMX0."""
    return maximum(_rows(rows, rows_2), "max_del_ew_24m", lambda r: r["ctradeamo"] == "AMO1BMX0")


def calculate_all(rows: List[Row], rows_2: Optional[List[Row]] = None) -> dict[str, float]:
    """Entrada: créditos TL y tipos de cambio; salida: 26 variables de accionistas.

    Devuelve ``{nombre_variable: float}`` para una solicitud y prepara las filas
    una sola vez. ``math.nan`` representa faltantes SAS; hay supuestos señalados.
    """
    data = _rows(rows, rows_2)
    return {name: globals()[f"calculate_{name}"](data) for name in (
        "apctctas_uti80mas", "tctasabu12mtraamo0bmx0", "asummxsdov_hip0",
        "maxuti_trasunsbmx0", "ctsincat9m_trarev1bmx0_a", "ctas_mop_punt2mastraamo1bmx0",
        "apctsdovlin_traser0bmx0", "pctctas_mopp2mascre1", "aprouti_trasunsbmx1",
        "tctasabu6mamo0", "max_del_st_18m_tracre1bmx1", "prouti_hip0",
        "mean_del_st_12m_traser0bmx1", "amaxuti_trasunsbmx0", "prolinea_per0",
        "aprolinea_per0", "tctasabu9mper0", "pctctasven_u13_24m_t",
        "csumlinea_tracre0bmx0", "mean_del_lw_18m_per0", "aprouti_traamo0bmx0",
        "pctctas_pctmop1_6m_1006m", "ctas_mop_punt8mastraamo0bmx0",
        "maxuti_trarv21bmx0", "meannoatr12m_t", "max_del_ew_24m_traamo1bmx0",
    )}
