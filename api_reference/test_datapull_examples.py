"""Pruebas de regresión de las 14 funciones **Datapull TL**.

Entrada: los dos CSV Datapull, ``datapull_expected_output.json`` y los
catálogos PFAEs/Accionistas. Salida: ``unittest`` informa diferencias por
variable y errores en reglas unitarias de historial/otorgante.
Comando: ``python -m api_reference.test_datapull_examples -v``.

El baseline procede de estas funciones explicativas, no de una ejecución
PySpark productiva; las pruebas demuestran reproducibilidad, no equivalencia.
"""

from __future__ import annotations

import csv
import json
import math
import unittest
from pathlib import Path

from . import datapull_acc, datapull_pfaes

DATA = Path(__file__).parent / "sample_data"
PROJECT = Path(__file__).resolve().parent.parent


def read_csv(path: Path) -> list[dict[str, str]]:
    """Entrada: CSV con encabezado; salida: filas como diccionarios de texto."""
    with path.open(newline="", encoding="utf-8") as source:
        return list(csv.DictReader(source))


def credit(**changes: object) -> dict[str, object]:
    """Salida: un crédito mínimo válido, con cambios para una regla unitaria."""
    row: dict[str, object] = {
        "id_ref": "202112317990049362",
        "id_seq": "73763953",
        "vintage": "2021-12-01",
        "mis_date": "2021-12-01",
        "dt_rcnt_pymt_hist": "2021-12-01",
        "pymts_hist": "0" * 24,
        "id_con": "CC",
        "typ_cr": "R",
        "nm_grntor": "BANCO",
        "amt_out_dt_remn": 0,
        "amt_morosity": 0,
        "no_out_dt_pymts": 0,
        "no_pymts": 1,
    }
    row.update(changes)
    return row


class DatapullOutputTests(unittest.TestCase):
    """Ejecuta las cadenas completas y cada una de las 14 funciones públicas."""

    @classmethod
    def setUpClass(cls) -> None:
        """Lee entradas/baseline y calcula una vez ambas cadenas."""
        cls.rows = {
            "datapull_tl_pfaes": read_csv(DATA / "datapull_pfaes_input.csv"),
            "datapull_tl_accionistas": read_csv(DATA / "datapull_acc_input.csv"),
        }
        with (DATA / "datapull_expected_output.json").open(encoding="utf-8") as source:
            cls.expected = json.load(source)
        cls.actual = {
            "datapull_tl_pfaes": datapull_pfaes.calculate_all(cls.rows["datapull_tl_pfaes"]),
            "datapull_tl_accionistas": datapull_acc.calculate_all(cls.rows["datapull_tl_accionistas"]),
        }

    def assert_component_output(self, component: str) -> None:
        """Compara nombres y valores finales con tolerancia numérica."""
        expected = self.expected[component]
        actual = self.actual[component]
        self.assertEqual(set(actual), set(expected))
        for name, expected_value in expected.items():
            with self.subTest(component=component, variable=name):
                self.assertTrue(math.isclose(
                    actual[name], expected_value, rel_tol=1e-12, abs_tol=1e-12,
                ))

    def test_pfaes_expected_output(self) -> None:
        """Contrasta las 10 variables Datapull TL PFAEs."""
        self.assert_component_output("datapull_tl_pfaes")

    def test_accionistas_expected_output(self) -> None:
        """Contrasta las 4 variables Datapull TL Accionistas."""
        self.assert_component_output("datapull_tl_accionistas")

    def test_individual_functions_and_catalogs(self) -> None:
        """Cada calculate_variable coincide con calculate_all y su catálogo."""
        settings = (
            ("datapull_tl_pfaes", "pfae", datapull_pfaes),
            ("datapull_tl_accionistas", "accionistas", datapull_acc),
        )
        for component, catalog_name, module in settings:
            catalog = read_csv(PROJECT / "model_var_reference" / f"{catalog_name}_componente.csv")
            expected_names = {
                row["vars"].lower() for row in catalog
                if row["proceso"].strip().upper() == "DATAPULL"
            }
            self.assertEqual(set(self.actual[component]), expected_names)
            for name in expected_names:
                with self.subTest(component=component, function=name):
                    function = getattr(module, f"calculate_{name}")
                    self.assertTrue(math.isclose(
                        function(self.rows[component]), self.actual[component][name],
                        rel_tol=1e-12, abs_tol=1e-12,
                    ))

    def test_streaks_and_weighted_total(self) -> None:
        """Un vector con 3 doses, 3 cuatros y 3 sietes conserva cada métrica."""
        rows = [credit(pymts_hist="222444777" + "0" * 15)]
        self.assertEqual(datapull_acc.calculate_total_mx_streak_2m(rows), 3.0)
        self.assertEqual(datapull_pfaes.calculate_total_rmx_streak_4m(rows), 3 / 24)
        self.assertEqual(datapull_pfaes.calculate_total_rmx_streak_7m(rows), 3 / 24)
        self.assertEqual(datapull_pfaes.calculate_total_max_mop_full(rows), 7.0)
        # La razón completa es 69/735; la salida final se trunca a tres decimales.
        self.assertEqual(datapull_acc.calculate_total_rchp_2m(rows), 0.093)

    def test_alignment_fill_and_personal_view(self) -> None:
        """Dos meses Y y una X inicial producen 00112 y vista original 5."""
        rows = [credit(
            id_con="PL", pymts_hist="X12",
            vintage="2022-02-01", mis_date="2022-02-01",
        )]
        self.assertEqual(datapull_acc.calculate_personal_min_view(rows), 5.0)
        self.assertEqual(datapull_acc.calculate_total_mx_streak_2m(rows), 1.0)
        self.assertEqual(datapull_pfaes.calculate_total_max_mop_full(rows), 2.0)

    def test_no_banamex_preserves_literal_or(self) -> None:
        """Un otorgante solo BANAMEX entra porque no contiene SOFOM (OR literal)."""
        rows = [credit(nm_grntor="BANAMEX", no_out_dt_pymts=1, no_pymts=2)]
        self.assertEqual(datapull_pfaes.calculate_pct_outp_cliente_no_banamex(rows), 0.5)

    def test_original_null_join_bug_is_optional(self) -> None:
        """Sin filas producto/total reproduce el nulo del bug o su desactivación."""
        rows = [credit(pymts_hist="", dt_rcnt_pymt_hist="")]
        affected = {
            "total_mx_streak_2m",
            "personal_min_view",
            "total_rchp_2m",
        }
        actual = datapull_acc.calculate_all(rows)
        disabled = datapull_acc.calculate_all(
            rows, preserve_original_null_join_bug=False
        )
        self.assertEqual(actual["sdo_moroso_cliente"], 0.0)
        for name in affected:
            with self.subTest(variable=name):
                self.assertTrue(math.isnan(actual[name]))
                self.assertEqual(disabled[name], -3.0)
                function = getattr(datapull_acc, f"calculate_{name}")
                self.assertTrue(math.isnan(function(rows)))
                self.assertEqual(
                    function(rows, preserve_original_null_join_bug=False), -3.0
                )

    def test_existing_aggregate_rows_keep_minus_three(self) -> None:
        """El nulo del join no sustituye faltantes dentro de una fila existente."""
        rows = [credit(pymts_hist="0" * 24)]
        self.assertEqual(datapull_acc.calculate_personal_min_view(rows), -3.0)
        self.assertEqual(datapull_acc.calculate_total_rchp_2m(rows), -3.0)
        self.assertEqual(datapull_acc.calculate_total_mx_streak_2m(rows), 0.0)

    def test_missing_history_opt_out_and_invalid_mop(self) -> None:
        """La emulación desactivada devuelve -3; un MOP desconocido se rechaza."""
        self.assertEqual(
            datapull_acc.calculate_total_mx_streak_2m(
                [], preserve_original_null_join_bug=False
            ),
            -3.0,
        )
        self.assertEqual(
            datapull_acc.calculate_total_rchp_2m(
                [], preserve_original_null_join_bug=False
            ),
            -3.0,
        )
        self.assertEqual(datapull_pfaes.calculate_pfae_min_rchp_1m([]), -3.0)
        with self.assertRaisesRegex(ValueError, "Código MOP no soportado"):
            datapull_pfaes.calculate_total_max_mop_full([credit(pymts_hist="Z" + "0" * 23)])


if __name__ == "__main__":
    unittest.main()
