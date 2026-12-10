"""Variables SAS de PFAEs a partir de créditos TL y consultas IQ.

CONTRATO COMÚN DE LAS 13 VARIABLES TL
-------------------------------------
Entrada: ``rows`` contiene diccionarios de créditos de una misma solicitud,
identificada por ``id_ref`` (prefijo YYYYMMDD de consulta) e ``id_seq`` (o
``id_seq_hist``). Usa los campos TL documentados en ``prepare_tl_rows``.
``rows_2`` es opcional y contiene observaciones diarias de tipos de cambio con
``mes_actualizacion``/``fecha``, ``tipo_usd`` y ``tipo_udi``; no tiene que estar
limitada a la solicitud. Ambas entradas aceptan valores numéricos como números
o cadenas y nombres de columnas en cualquier capitalización. Una función
individual puede recibir ``rows`` crudas o ya preparadas; en este último caso no
vuelve a necesitar ``rows_2``.

Salida: un único ``float`` por solicitud. ``math.nan`` equivale a faltante SAS
y debe convertirse a ``null`` al producir JSON estricto. ``ratio_100`` devuelve
proporciones entre 0 y 1 (no porcentajes de 0 a 100), truncadas a dos decimales,
o códigos negativos especiales. No hay efectos laterales.

Las tres variables IQ reciben otra tabla equivalente a ``CI_S.INT_IBC_IQ_PYME``
y reproducen ``iq_pfaes.sas``. Sus campos y filtros se detallan en sus docstrings.
"""

from __future__ import annotations

from typing import List, Optional

from .common import Row, as_date, months_between, normalise_rows, ratio_100, reference_date, s
from .tl_common import average, maximum, prepare_tl_rows, total


def _rows(rows: List[Row], rows_2: Optional[List[Row]] = None) -> List[Row]:
    return prepare_tl_rows(rows, rows_2, model="pfaes")


def calculate_apctsdovlin_hip0(rows: List[Row], rows_2: Optional[List[Row]] = None) -> float:
    """Entrada: créditos TL y tipos de cambio; salida: saldo vencido/línea no hipotecaria.

    SQLRatio(MAXSDO de no hipotecarios abiertos vencidos / MAXLINEA abierta).
    """
    data = _rows(rows, rows_2)
    numerator = total(data, "maxsdo", lambda r: r["f_hipo"] == 0 and r["abierta"] == 1 and r["f_sdoven"] == 1)
    denominator = total(data, "maxlinea", lambda r: r["abierta"] == 1)
    return ratio_100(numerator, denominator)


def calculate_meannoatr6m_a(rows: List[Row], rows_2: Optional[List[Row]] = None) -> float:
    """Entrada: créditos TL y tipos de cambio; salida: MEAN(noatr6m) de abiertos."""
    return average(_rows(rows, rows_2), "noatr6m", lambda r: r["abierta"] == 1)


def calculate_autil_rev1(rows: List[Row], rows_2: Optional[List[Row]] = None) -> float:
    """Entrada: créditos TL y tipos de cambio; salida: utilización revolvente abierta.

    SQLRatio(SUM(maxsdo) / SUM(maxlinea)) con ELSE faltante en cada agregación.
    """
    data = _rows(rows, rows_2)
    numerator = total(data, "maxsdo", lambda r: r["f_rev"] == 1 and r["abierta"] == 1, else_missing=True)
    denominator = total(data, "maxlinea", lambda r: r["f_rev"] == 1 and r["abierta"] == 1, else_missing=True)
    return ratio_100(numerator, denominator)


def calculate_mean_del_ew_24m_rev1(rows: List[Row], rows_2: Optional[List[Row]] = None) -> float:
    """Entrada: créditos TL y tipos de cambio; salida: media EW a 24 meses de revolventes."""
    return average(_rows(rows, rows_2), "mean_del_ew_24m", lambda r: r["f_rev"] == 1)


def calculate_aprouti_ser0(rows: List[Row], rows_2: Optional[List[Row]] = None) -> float:
    """Entrada: créditos TL y tipos de cambio; salida: utilización media abierta no servicios."""
    return average(_rows(rows, rows_2), "utilizacion", lambda r: r["f_servicios"] == 0 and r["abierta"] == 1)


def calculate_mean_del_lw_12m_trahip0bmx0(rows: List[Row], rows_2: Optional[List[Row]] = None) -> float:
    """Entrada: créditos TL y tipos de cambio; salida: media LW a 12 meses.

    Equivalente SQL: MEAN(mean_del_lw_12m) WHERE CTradeHip = 'Hip0Bmx0'.
    """
    return average(_rows(rows, rows_2), "mean_del_lw_12m", lambda r: r["ctradehip"] == "HIP0BMX0")


def calculate_aprouti_auto(rows: List[Row], rows_2: Optional[List[Row]] = None) -> float:
    """Entrada: créditos TL y tipos de cambio; salida: utilización media abierta no auto."""
    return average(_rows(rows, rows_2), "utilizacion", lambda r: r["f_auto"] == 0 and r["abierta"] == 1)


def calculate_mean_del_ew_18m_rev1(rows: List[Row], rows_2: Optional[List[Row]] = None) -> float:
    """Entrada: créditos TL y tipos de cambio; salida: media EW a 18 meses de revolventes."""
    return average(_rows(rows, rows_2), "mean_del_ew_18m", lambda r: r["f_rev"] == 1)


def calculate_prouti_trasunsbmx1(rows: List[Row], rows_2: Optional[List[Row]] = None) -> float:
    """Entrada: créditos TL y tipos de cambio; salida: utilización media de SUNSBMX1."""
    return average(_rows(rows, rows_2), "utilizacion", lambda r: r["ctradesec"] == "SUNSBMX1")


def calculate_mean_del_ew_24m_cre1(rows: List[Row], rows_2: Optional[List[Row]] = None) -> float:
    """Entrada: créditos TL y tipos de cambio; salida: media EW a 24 meses de crediticios."""
    return average(_rows(rows, rows_2), "mean_del_ew_24m", lambda r: r["f_crediticio"] == 1)


def calculate_pctctasincat12m_otr0_a(rows: List[Row], rows_2: Optional[List[Row]] = None) -> float:
    """Entrada: créditos TL y tipos de cambio; salida: proporción con incrementos MOP.

    Cuenta abiertas no OTR con noincatr12m > 0 sobre todas las abiertas no OTR.
    """
    data = _rows(rows, rows_2)
    condition = lambda r: r["f_otr"] == 0 and r["abierta"] == 1
    numerator = sum(condition(r) and r.get("noincatr12m", 0) > 0 for r in data)
    denominator = sum(condition(r) for r in data)
    return ratio_100(float(numerator), float(denominator))


def calculate_aprouti_traamo0bmx1(rows: List[Row], rows_2: Optional[List[Row]] = None) -> float:
    """Entrada: créditos TL y tipos de cambio; salida: utilización media abierta AMO0BMX1."""
    return average(_rows(rows, rows_2), "utilizacion", lambda r: r["ctradeamo"] == "AMO0BMX1" and r["abierta"] == 1)


def calculate_mean_del_ew_24m_trasunsbmx1(rows: List[Row], rows_2: Optional[List[Row]] = None) -> float:
    """Entrada: créditos TL y tipos de cambio; salida: media EW a 24 meses de SUNSBMX1."""
    return average(_rows(rows, rows_2), "mean_del_ew_24m", lambda r: r["ctradesec"] == "SUNSBMX1")


def _consulted_at(row: Row) -> object:
    """Fecha canónica DT_RQST_BUR; los alias solo facilitan reutilizar ejemplos."""
    return as_date(
        row.get("dt_rqst_bur") or row.get("fecha_consulta")
        or row.get("dt_cons") or row.get("dt_rpt")
    )


def _consultas_conmiuk(rows: List[Row], last_day: int) -> float:
    """Equivalente SQL: SUM(dias <= límite AND TYP_CON IN ('MI','UK'))."""
    data = normalise_rows(rows)
    inquiry_date = reference_date(data)
    if inquiry_date is None:
        return 0.0
    count = 0
    for row in data:
        consulted = _consulted_at(row)
        # El SAS no tiene cota inferior: las antigüedades negativas también cuentan.
        if consulted and (inquiry_date - consulted).days <= last_day and s(row.get("typ_con")) in {"MI", "UK"}:
            count += 1
    return float(count)


def calculate_no_consult91d_conmiuk(rows: List[Row]) -> float:
    """Entrada: consultas IQ de una solicitud; salida: conteo CONMIUK como float.

    Cada diccionario requiere ``id_ref``, ``id_seq`` (o ``id_seq_hist``),
    ``dt_rqst_bur``, ``mis_date`` y ``typ_con``. La llave ``id_ref`` empieza por
    la fecha YYYYMMDD de llamada; el corte del cálculo es ``mis_date``. Cuenta
    filas con antigüedad <=91 días y ``typ_con`` MI/UK, sin cota inferior ni
    deduplicación. No se exige prefiltrar la tabla.
    """
    return _consultas_conmiuk(rows, 91)


def calculate_no_consult181d_conmiuk(rows: List[Row]) -> float:
    """Entrada: consultas IQ de una solicitud; salida: conteo CONMIUK como float.

    Usa los mismos campos que ``calculate_no_consult91d_conmiuk`` y el límite
    inclusivo de 181 días. También incluye antigüedades negativas y duplicados.
    """
    return _consultas_conmiuk(rows, 181)


def calculate_no_consde4a9m(rows: List[Row]) -> float:
    """Entrada: consultas IQ de una solicitud; salida: conteo mensual como float.

    Requiere ``dt_rqst_bur`` y ``mis_date`` además de la llave. Cuenta filas con
    INTCK MONTH de 4 a 9, inclusive: cambios de mes calendario, sin considerar
    el día. A diferencia de las otras dos variables, **no filtra TYP_CON** ni
    deduplica. ``fecha_consulta``/``dt_cons``/``dt_rpt`` son alias de compatibilidad.
    """
    data = normalise_rows(rows)
    inquiry_date = reference_date(data)
    if inquiry_date is None:
        return 0.0
    return float(sum(
        (months := months_between(_consulted_at(row), inquiry_date)) is not None
        and 4 <= months <= 9
        for row in data
    ))


def calculate_all(rows: List[Row], rows_2: Optional[List[Row]] = None,
                  rows_3: Optional[List[Row]] = None) -> dict[str, float]:
    """Entrada: TL, tipos de cambio y consultas IQ; salida: 16 variables PFAEs.

    ``rows`` contiene créditos de una solicitud, ``rows_2`` tipos de cambio y
    ``rows_3`` consultas IQ de esa misma solicitud, sin prefiltrar ``typ_con``.
    Devuelve ``{nombre_variable: float}``: 13 reglas TL y tres reglas IQ
    documentadas en SAS. Los faltantes SAS se representan con ``math.nan``.
    """
    data = _rows(rows, rows_2)
    output = {name: globals()[f"calculate_{name}"](data) for name in (
        "apctsdovlin_hip0", "meannoatr6m_a", "autil_rev1", "mean_del_ew_24m_rev1",
        "aprouti_ser0", "mean_del_lw_12m_trahip0bmx0", "aprouti_auto",
        "mean_del_ew_18m_rev1", "prouti_trasunsbmx1", "mean_del_ew_24m_cre1",
        "pctctasincat12m_otr0_a", "aprouti_traamo0bmx1", "mean_del_ew_24m_trasunsbmx1",
    )}
    output.update({
        "No_Consult91d_CONMIUK": calculate_no_consult91d_conmiuk(rows_3 or []),
        "No_ConsDe4a9m": calculate_no_consde4a9m(rows_3 or []),
        "No_Consult181d_CONMIUK": calculate_no_consult181d_conmiuk(rows_3 or []),
    })
    return output
