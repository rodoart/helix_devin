"""Consolidación posterior de Accionistas SAS y Datapull TL por participación.

NIVEL DE CÁLCULO
----------------
Las 26 variables SAS y las 4 Datapull se calculan primero por solicitud
``id_ref,id_seq``. Este módulo no cambia esas reglas ni mezcla créditos de
secuencias distintas. Después consolida las variables ya calculadas al nivel
``id_ref`` (cliente/referencia), usando una participación por cada ``id_seq``.
No es una agregación de créditos ni una nueva variable del pipeline original.

ENTRADA
-------
``rows``/``rows_sas``/``rows_datapull`` son listas de diccionarios; pueden
contener varios ``id_ref`` y varios ``id_seq``. Cada fila debe tener
``provicional_participacion`` numérica en escala de porcentaje: 1.5, 15 y 100
significan 1.5%, 15% y 100%. Todas las filas de una misma llave deben repetir
la misma participación. Se rechazan faltantes, valores no numéricos, valores
fuera de 0–100 y participaciones inconsistentes.

Los identificadores pueden llegar como:

- ``app_id='20251201990615689_56262154'``;
- el mismo valor combinado en ``id_ref``;
- ``id_ref='20251201990615689'`` e ``id_seq='56262154'`` por separado;
- ``id_seq='5.6262154E7'`` o el equivalente dentro de ``app_id``.

``id_seq_hist`` también se acepta para SAS. La normalización crea copias con
``id_ref`` e ``id_seq`` separados, canónicos y en texto, además de ``app_id``
como ``<id_ref>_<id_seq>``. Usa ``Decimal`` y nunca convierte el identificador
a ``float``. Un número binario que ya haya perdido dígitos antes de entrar a
este módulo no es recuperable; los identificadores deben transportarse como
texto o enteros exactos.

``rows_2`` es la tabla opcional de tipos de cambio que ya usa
``accionistas.calculate_all``. Datapull no necesita tablas adicionales.

SALIDA
------
Cada función devuelve ``{id_ref: {variable_final: valor_ponderado}}``. Para
cada variable y referencia calcula, sobre todas sus secuencias::

    SUM(variable[id_seq] * provicional_participacion[id_seq] / 100)

No vuelve a truncar, no transforma códigos negativos especiales y no normaliza
las participaciones para que sumen 100. Una suma distinta de 100 es una
decisión/dato de negocio, no algo que esta capa deba corregir silenciosamente.
``math.nan`` se propaga y debe serializarse como ``null`` en JSON estricto.
Las listas y los diccionarios recibidos no se modifican.
"""

from __future__ import annotations

import math
from decimal import Decimal, InvalidOperation
from typing import Callable, List, Optional

from . import accionistas, datapull_acc
from .common import Row

PARTICIPATION_FIELD = "provicional_participacion"


def _integer_text(value: object, field: str) -> str:
    """Entrada: entero, decimal o texto; salida: entero canónico sin exponente."""
    if value is None or (isinstance(value, str) and not value.strip()):
        raise ValueError(f"{field} es obligatorio")
    try:
        number = Decimal(str(value).strip())
    except (InvalidOperation, ValueError) as error:
        raise ValueError(f"{field} no es un identificador válido: {value!r}") from error
    if not number.is_finite() or number != number.to_integral_value() or number < 0:
        raise ValueError(f"{field} debe ser un entero no negativo: {value!r}")
    return format(number.to_integral_value(), "f")


def normalize_app_id(app_id: object) -> tuple[str, str]:
    """Separa y normaliza ``<id_ref>_<id_seq>`` sin pérdida por notación científica.

    Entrada: por ejemplo ``20251201990615689_5.6262154E7``.
    Salida: ``('20251201990615689', '56262154')``. Debe haber exactamente un
    separador entre ambos identificadores; los espacios extremos se ignoran.
    """
    if app_id is None:
        raise ValueError("app_id es obligatorio")
    parts = str(app_id).strip().split("_")
    if len(parts) != 2:
        raise ValueError(f"app_id debe tener el formato <id_ref>_<id_seq>: {app_id!r}")
    return _integer_text(parts[0], "id_ref"), _integer_text(parts[1], "id_seq")


def build_app_id(id_ref: object, id_seq: object) -> str:
    """Entrada: identificadores separados; salida: ``app_id`` combinado canónico."""
    reference = _integer_text(id_ref, "id_ref")
    sequence = _integer_text(id_seq, "id_seq")
    return f"{reference}_{sequence}"


def _normalise_identifiers(row: Row) -> Row:
    """Entrada: una fila cruda; salida: copia con llaves separadas y ``app_id``."""
    data = {str(key).lower(): value for key, value in row.items()}
    separate_ref = data.get("id_ref")
    separate_seq = data.get("id_seq_hist") or data.get("id_seq")
    combined = data.get("app_id")
    if combined is None or (isinstance(combined, str) and not combined.strip()):
        if separate_ref is not None and "_" in str(separate_ref):
            combined = separate_ref
        else:
            combined = build_app_id(separate_ref, separate_seq)
    reference, sequence = normalize_app_id(combined)
    data["id_ref"] = reference
    data["id_seq"] = sequence
    data["app_id"] = build_app_id(reference, sequence)
    if "id_seq_hist" in data:
        data["id_seq_hist"] = sequence
    return data


def normalise_accionistas_rows(rows: List[Row]) -> List[Row]:
    """Normaliza identificadores de filas SAS o Datapull sin cambiar las entradas.

    Entrada: filas en cualquiera de los formatos documentados en el módulo.
    Salida: copias listas para agrupar por ``id_ref,id_seq``. Esta función sólo
    normaliza llaves; la validación de participación ocurre al ponderar.
    """
    return [_normalise_identifiers(row) for row in rows]


def _participation(value: object, key: tuple[str, str]) -> Decimal:
    """Entrada: porcentaje y llave; salida: Decimal validado en el rango 0–100."""
    if value is None or (isinstance(value, str) and not value.strip()):
        raise ValueError(f"Falta {PARTICIPATION_FIELD} para {key}")
    try:
        percentage = Decimal(str(value).strip())
    except (InvalidOperation, ValueError) as error:
        raise ValueError(f"Participación inválida para {key}: {value!r}") from error
    if not percentage.is_finite() or not Decimal(0) <= percentage <= Decimal(100):
        raise ValueError(f"La participación debe estar entre 0 y 100 para {key}: {value!r}")
    return percentage


def _weighted_by_reference(
    rows: List[Row], calculator: Callable[[List[Row]], dict[str, float]]
) -> dict[str, dict[str, float]]:
    """Aplica una calculadora por secuencia y consolida sus salidas por referencia."""
    groups: dict[tuple[str, str], List[Row]] = {}
    percentages: dict[tuple[str, str], Decimal] = {}
    for raw_row in rows:
        row = _normalise_identifiers(raw_row)
        key = (row["id_ref"], row["id_seq"])
        percentage = _participation(row.get(PARTICIPATION_FIELD), key)
        if key in percentages and percentages[key] != percentage:
            raise ValueError(f"Participaciones distintas para la misma llave {key}")
        percentages[key] = percentage
        groups.setdefault(key, []).append(row)

    by_sequence = {key: calculator(group) for key, group in groups.items()}
    result: dict[str, dict[str, float]] = {}
    references = sorted({key[0] for key in groups})
    for reference in references:
        keys = [key for key in groups if key[0] == reference]
        variable_sets = [set(by_sequence[key]) for key in keys]
        if any(names != variable_sets[0] for names in variable_sets[1:]):
            raise ValueError(f"Las secuencias de {reference} no devolvieron las mismas variables")
        weighted: dict[str, float] = {}
        for name in by_sequence[keys[0]]:
            # Equivalente a SUM(valor * participacion / 100) GROUP BY id_ref.
            weighted[name] = math.fsum(
                by_sequence[key][name] * float(percentages[key] / Decimal(100))
                for key in keys
            )
        result[reference] = weighted
    return result


def calculate_sas_con_participacion(
    rows: List[Row], rows_2: Optional[List[Row]] = None
) -> dict[str, dict[str, float]]:
    """Calcula las 26 SAS por ``id_ref,id_seq`` y las pondera por ``id_ref``.

    Entrada: créditos SAS Accionistas con identificadores en cualquiera de los
    formatos del módulo y ``provicional_participacion``; ``rows_2`` contiene los
    tipos de cambio opcionales. Salida: un diccionario por referencia con las
    mismas 26 llaves de ``accionistas.calculate_all`` y valores ponderados.
    """
    return _weighted_by_reference(rows, lambda group: accionistas.calculate_all(group, rows_2))


def calculate_datapull_con_participacion(
    rows: List[Row], *, preserve_original_null_join_bug: bool = True
) -> dict[str, dict[str, float]]:
    """Calcula las 4 Datapull ACC por ``id_ref,id_seq`` y las pondera por ``id_ref``.

    Entrada: créditos Datapull TL ACC con ``app_id`` combinado o llaves separadas
    y ``provicional_participacion``. Antes de llamar a ``datapull_acc`` separa el
    identificador: sus agregaciones son por solicitud, no sólo por ``id_ref``.
    Salida: las mismas 4 variables por referencia, sin repetir su truncamiento.
    El parámetro conserva o desactiva el bug de nulos posteriores al join del
    Datapull TL original; un ``math.nan`` se propaga durante la ponderación.
    """
    return _weighted_by_reference(
        rows,
        lambda group: datapull_acc.calculate_all(
            group,
            preserve_original_null_join_bug=preserve_original_null_join_bug,
        ),
    )


def calculate_all_con_participacion(
    rows_sas: List[Row],
    rows_datapull: List[Row],
    rows_2: Optional[List[Row]] = None,
    *,
    preserve_original_null_join_bug: bool = True,
) -> dict[str, dict[str, float]]:
    """Une las 26 SAS y 4 Datapull ya ponderadas para cada ``id_ref``.

    Entrada: tabla SAS, tabla Datapull y tipos de cambio opcionales. Ambas tablas
    deben cubrir exactamente las mismas referencias; cada una puede tener varias
    secuencias y créditos. Salida: 30 variables por referencia. La unión ocurre
    después de calcular por secuencia y ponderar cada fuente, no mediante un join
    de créditos entre SAS y Datapull. El último parámetro controla exclusivamente
    la emulación del bug de nulos del Datapull TL ACC original.
    """
    sas = calculate_sas_con_participacion(rows_sas, rows_2)
    datapull = calculate_datapull_con_participacion(
        rows_datapull,
        preserve_original_null_join_bug=preserve_original_null_join_bug,
    )
    if set(sas) != set(datapull):
        raise ValueError("SAS y Datapull deben contener los mismos id_ref")
    return {reference: {**sas[reference], **datapull[reference]} for reference in sas}
