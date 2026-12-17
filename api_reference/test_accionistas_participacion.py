"""Pruebas de normalización y consolidación posterior por participación.

Entrada: identificadores combinados/separados, créditos mínimos Datapull y los
CSV sintéticos SAS/tipos de cambio. Salida: ``unittest`` valida la fórmula por
``id_ref``, el aislamiento de ``id_seq`` y los errores de datos de entrada.
Comando: ``python -m api_reference.test_accionistas_participacion -v``.
"""

from __future__ import annotations

import copy
import csv
import math
import unittest
from pathlib import Path

from . import accionistas
from .accionistas_participacion import (
    build_app_id,
    calculate_all_con_participacion,
    calculate_datapull_con_participacion,
    calculate_sas_con_participacion,
    normalise_accionistas_rows,
    normalize_app_id,
)

DATA = Path(__file__).parent / "sample_data"
REF = "20251201990615689"
SEQ = "56262154"


def read_csv(name: str) -> list[dict[str, str]]:
    """Entrada: nombre de un CSV de prueba; salida: filas como diccionarios."""
    with (DATA / name).open(newline="", encoding="utf-8") as source:
        return list(csv.DictReader(source))


def credit(app_id: str, participation: object, amount: object, history: str) -> dict[str, object]:
    """Salida: un crédito Datapull mínimo con participación y corte consistente."""
    return {
        "app_id": app_id,
        "provicional_participacion": participation,
        "mis_date": "2025-12-01",
        "vintage": "2025-12-01",
        "dt_rcnt_pymt_hist": "2025-12-01",
        "pymts_hist": history,
        "id_con": "PL",
        "typ_cr": "I",
        "nm_grntor": "BANCO",
        "amt_morosity": amount,
        "amt_out_dt_remn": 0,
        "no_out_dt_pymts": 0,
        "no_pymts": 1,
    }


class IdentifierTests(unittest.TestCase):
    """Comprueba conversiones exactas sin usar float para los identificadores."""

    def test_scientific_app_id(self) -> None:
        """La secuencia científica recupera todos sus dígitos enteros."""
        self.assertEqual(normalize_app_id(f"{REF}_5.6262154E7"), (REF, SEQ))
        self.assertEqual(build_app_id(REF, "5.6262154E7"), f"{REF}_{SEQ}")

    def test_separate_combined_and_hist_identifiers(self) -> None:
        """SAS separado y Datapull combinado producen las mismas llaves canónicas."""
        rows = normalise_accionistas_rows([
            {"id_ref": REF, "id_seq_hist": "5.6262154E7"},
            {"id_ref": f"{REF}_5.6262154E7"},
            {"APP_ID": f"{REF}_{SEQ}"},
        ])
        self.assertEqual(
            [(row["id_ref"], row["id_seq"], row["app_id"]) for row in rows],
            [(REF, SEQ, f"{REF}_{SEQ}")] * 3,
        )
        self.assertEqual(rows[0]["id_seq_hist"], SEQ)

    def test_invalid_identifiers(self) -> None:
        """Faltantes, decimales no enteros y formatos ambiguos se rechazan."""
        for value in (None, f"{REF}_5.5", REF, f"{REF}_NaN"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                normalize_app_id(value)


class ParticipationTests(unittest.TestCase):
    """Valida ponderación, agrupación y tratamiento explícito de errores."""

    def assert_number(self, actual: float, expected: float) -> None:
        """Compara floats y considera equivalentes los NaN de ambas salidas."""
        if math.isnan(expected):
            self.assertTrue(math.isnan(actual))
        else:
            self.assertTrue(math.isclose(actual, expected, rel_tol=1e-12, abs_tol=1e-12))

    def datapull_rows(self) -> list[dict[str, object]]:
        """Salida: dos secuencias con valores distintos y otra referencia de control."""
        return [
            credit(f"{REF}_5.6262154E7", 25, 100, "222"),
            credit("20251201990615690_56262155", 100, 40, "22"),
            dict(credit(f"{REF}_56262155", 75, 200, "22"), id_ref=f"{REF}_56262155"),
        ]

    def test_datapull_manual_formula_and_references(self) -> None:
        """Calcula por secuencia y sólo después aplica SUM(valor*porcentaje/100)."""
        rows = self.datapull_rows()
        original = copy.deepcopy(rows)
        actual = calculate_datapull_con_participacion(rows)
        self.assertEqual(rows, original)
        self.assertEqual(set(actual), {REF, "20251201990615690"})
        expected = {
            "sdo_moroso_cliente": 100 * 0.25 + 200 * 0.75,
            "personal_min_view": 3 * 0.25 + 2 * 0.75,
            "total_mx_streak_2m": 3 * 0.25 + 2 * 0.75,
            "total_rchp_2m": 0.5,
        }
        self.assertEqual(set(actual[REF]), set(expected))
        for name, value in expected.items():
            with self.subTest(variable=name):
                self.assert_number(actual[REF][name], value)
        self.assertEqual(actual["20251201990615690"]["sdo_moroso_cliente"], 40.0)

    def test_datapull_null_join_bug_option_propagates(self) -> None:
        """La capa superior propaga el nulo del bug o permite desactivarlo."""
        row = credit(f"{REF}_{SEQ}", 100, 0, "")
        row["dt_rcnt_pymt_hist"] = ""
        actual = calculate_datapull_con_participacion([row])[REF]
        disabled = calculate_datapull_con_participacion(
            [row], preserve_original_null_join_bug=False
        )[REF]
        self.assertEqual(actual["sdo_moroso_cliente"], 0.0)
        for name in ("total_mx_streak_2m", "personal_min_view", "total_rchp_2m"):
            with self.subTest(variable=name):
                self.assertTrue(math.isnan(actual[name]))
                self.assertEqual(disabled[name], -3.0)

    def test_sas_matches_manual_weighting(self) -> None:
        """Las 26 SAS ponderadas coinciden con el cálculo manual por secuencia."""
        first = read_csv("accionistas_input.csv")
        second = copy.deepcopy(first)
        exchange = read_csv("tipos_cambio.csv")
        for row in first:
            row["app_id"] = f"{row['ID_REF']}_7.3763953E7"
            row["provicional_participacion"] = 40
        for row in second:
            row["ID_SEQ"] = "73763954"
            row["provicional_participacion"] = "60"
            row["AMT_OUT_DT_REMN"] = str(float(row["AMT_OUT_DT_REMN"]) * 2)
        actual = calculate_sas_con_participacion(first + second, exchange)
        reference = first[0]["ID_REF"]
        normalised = normalise_accionistas_rows(first + second)
        groups = {
            sequence: [row for row in normalised if row["id_seq"] == sequence]
            for sequence in ("73763953", "73763954")
        }
        values = {key: accionistas.calculate_all(group, exchange) for key, group in groups.items()}
        self.assertEqual(len(actual[reference]), 26)
        for name in values["73763953"]:
            with self.subTest(variable=name):
                expected = values["73763953"][name] * 0.4 + values["73763954"][name] * 0.6
                self.assert_number(actual[reference][name], expected)

    def test_combined_output_has_30_variables(self) -> None:
        """La unión final conserva 26 SAS y 4 Datapull para la misma referencia."""
        sas_rows = read_csv("accionistas_input.csv")
        for row in sas_rows:
            row["provicional_participacion"] = 100
        datapull_rows = [credit(f"{sas_rows[0]['ID_REF']}_7.3763953E7", 100, 10, "22")]
        result = calculate_all_con_participacion(
            sas_rows, datapull_rows, read_csv("tipos_cambio.csv")
        )
        self.assertEqual(len(result[sas_rows[0]["ID_REF"]]), 30)
        with self.assertRaisesRegex(ValueError, "mismos id_ref"):
            calculate_all_con_participacion(sas_rows, self.datapull_rows(), read_csv("tipos_cambio.csv"))

    def test_missing_invalid_and_inconsistent_participation(self) -> None:
        """No se imputan participaciones ni se aceptan valores fuera de 0–100."""
        base = credit(f"{REF}_{SEQ}", 50, 100, "22")
        invalid_values = (None, "", "abc", -0.01, 100.01, "NaN")
        for value in invalid_values:
            row = dict(base, provicional_participacion=value)
            with self.subTest(value=value), self.assertRaises(ValueError):
                calculate_datapull_con_participacion([row])
        with self.assertRaisesRegex(ValueError, "Participaciones distintas"):
            calculate_datapull_con_participacion([
                base, dict(base, provicional_participacion=60)
            ])


if __name__ == "__main__":
    unittest.main()
