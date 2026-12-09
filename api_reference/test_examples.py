"""Pruebas de regresión de los ejemplos Python con los CSV sintéticos.

Entrada: los cinco CSV de ``api_reference/sample_data``, el baseline
``expected_output.json`` y los catálogos de ``model_var_reference``.
Salida: ``unittest`` informa éxito o diferencias por componente y variable.
Comando desde la raíz: ``python -m api_reference.test_examples -v``.

El baseline describe la salida esperada de estas traducciones Python. No son
resultados capturados de SAS ni una certificación de equivalencia productiva.
"""

from __future__ import annotations

import csv
import json
import math
import unittest
from pathlib import Path

from . import accionistas, dnb, pfae
from .common import ratio_100
from .tl_common import prepare_tl_rows

DATA = Path(__file__).parent / "sample_data"
PROJECT = Path(__file__).resolve().parent.parent
CSV_NAMES = (
    "dnb_input.csv", "pfae_input.csv", "accionistas_input.csv",
    "tipos_cambio.csv", "iq_consultas_input.csv",
)


def read_csv(path: Path) -> list[dict[str, str]]:
    """Entrada: CSV con encabezado; salida: filas como diccionarios de texto."""
    with path.open(newline="", encoding="utf-8") as source:
        return list(csv.DictReader(source))


class ExampleOutputTests(unittest.TestCase):
    """Comprueba entradas, cobertura, filtros y 68 salidas del caso sintético."""

    @classmethod
    def setUpClass(cls) -> None:
        """Lee una vez los CSV y calcula las tres cadenas completas."""
        cls.inputs = {name: read_csv(DATA / name) for name in CSV_NAMES}
        with (DATA / "expected_output.json").open(encoding="utf-8") as source:
            cls.expected = json.load(source)
        fx = cls.inputs["tipos_cambio.csv"]
        cls.actual = {
            "dnb": dnb.calculate_all(cls.inputs["dnb_input.csv"]),
            "pfae": pfae.calculate_all(
                cls.inputs["pfae_input.csv"], fx, cls.inputs["iq_consultas_input.csv"]
            ),
            "accionistas": accionistas.calculate_all(
                cls.inputs["accionistas_input.csv"], fx
            ),
        }

    def assert_component_output(self, component: str) -> None:
        """Compara nombres y valores; null del JSON exige NaN en Python."""
        expected = self.expected[component]
        actual = self.actual[component]
        self.assertEqual(set(actual), set(expected), f"Cobertura distinta en {component}")
        for name, expected_value in expected.items():
            with self.subTest(component=component, variable=name):
                actual_value = actual[name]
                self.assertIsInstance(actual_value, float)
                if expected_value is None:
                    self.assertTrue(math.isnan(actual_value), "Se esperaba faltante SAS (NaN/null)")
                else:
                    self.assertFalse(math.isnan(actual_value), "No se esperaba un faltante")
                    self.assertTrue(
                        math.isclose(actual_value, expected_value, rel_tol=1e-12, abs_tol=1e-12),
                        f"Esperado={expected_value!r}; actual={actual_value!r}",
                    )

    def test_csv_inputs_have_15_rows(self) -> None:
        """Cada insumo sintético conserva los 15 registros solicitados."""
        for name, rows in self.inputs.items():
            with self.subTest(csv=name):
                self.assertEqual(len(rows), 15)

    def test_application_inputs_have_one_key(self) -> None:
        """Las tablas de solicitud usan una sola llave; tipos de cambio no la requieren."""
        for name in ("dnb_input.csv", "pfae_input.csv", "accionistas_input.csv", "iq_consultas_input.csv"):
            keys = {(row["ID_REF"], row["ID_SEQ"]) for row in self.inputs[name]}
            with self.subTest(csv=name):
                self.assertEqual(keys, {("202112317990049362", "73763953")})

    def test_dnb_expected_output(self) -> None:
        """Contrasta las 26 salidas DnB, incluidos los faltantes."""
        self.assert_component_output("dnb")

    def test_pfae_expected_output(self) -> None:
        """Contrasta 13 salidas TL y los tres conteos IQ supuestos."""
        self.assert_component_output("pfae")

    def test_accionistas_expected_output(self) -> None:
        """Contrasta las 26 salidas de accionistas y sus códigos especiales."""
        self.assert_component_output("accionistas")

    def test_model_variable_coverage(self) -> None:
        """Las salidas cubren exactamente las variables marcadas SAS en los catálogos."""
        for component in ("dnb", "pfae", "accionistas"):
            catalog = read_csv(PROJECT / "model_var_reference" / f"{component}_componente.csv")
            expected_names = {
                row["vars"].lower() for row in catalog if row["proceso"].strip().upper() == "SAS"
            }
            with self.subTest(component=component):
                self.assertEqual({name.lower() for name in self.actual[component]}, expected_names)

    def test_tl_filter_counts(self) -> None:
        """PFAEs excluye TYP=2 y accionistas excluye la observación AD."""
        self.assertEqual(len(prepare_tl_rows(self.inputs["pfae_input.csv"], model="pfaes")), 13)
        self.assertEqual(
            len(prepare_tl_rows(self.inputs["accionistas_input.csv"], model="accionistas")), 14
        )

    def test_ratio_special_cases(self) -> None:
        """Verifica dos códigos SAS y el truncamiento a dos decimales sin redondear."""
        self.assertEqual(ratio_100(0.0, 0.0), -9999911.0)
        self.assertEqual(ratio_100(math.nan, math.nan), -9999900.0)
        self.assertEqual(ratio_100(1.0, 3.0), 0.33)


if __name__ == "__main__":
    unittest.main()
