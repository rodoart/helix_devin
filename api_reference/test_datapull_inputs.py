"""Valida los CSV canónicos Datapull y su cobertura documental.

Entrada: ``datapull_pfaes_input.csv``, ``datapull_acc_input.csv``, los dos
catálogos de variables y ``notebook/07_datapull_online.md``.
Salida: ``unittest`` informa diferencias de esquema, ejemplos o documentación.
Comando: ``python -m api_reference.test_datapull_inputs -v``.

Estas pruebas no ejecutan PySpark ni comprueban valores de variables finales.
"""

from __future__ import annotations

import csv
import re
import unittest
from pathlib import Path

from .simulate_inputs import datapull_rows

DATA = Path(__file__).parent / "sample_data"
PROJECT = Path(__file__).resolve().parent.parent
DATASETS = {
    "pfaes": "datapull_pfaes_input.csv",
    "acc": "datapull_acc_input.csv",
}
REQUIRED_FIELDS = {
    "id_ref", "id_seq", "vintage", "mis_date", "dt_rcnt_pymt_hist",
    "dt_open", "dt_canc", "pymts_hist", "id_con", "typ_cr", "nm_grntor",
    "no_pymt_freq", "amt_curr_remn", "amt_out_dt_remn", "amt_cr_lmt",
    "amt_max_cr", "amt_pymt", "amt_morosity", "no_mth_lst_pymt",
    "no_out_dt_pymts", "no_pymts", "no_lates_6_mth", "no_lates_12_mth",
    "no_lates_24_mth", "ind_curr_mop", "ind_wrst_mop_24_mth",
    "ind_calification", "dt_morosity", "dt_lst_pymt", "dt_lst_buy",
    "dt_oldest_pymt_hist",
}
NUMERIC_FIELDS = {
    "amt_curr_remn", "amt_out_dt_remn", "amt_cr_lmt", "amt_max_cr",
    "amt_pymt", "amt_morosity", "no_mth_lst_pymt", "no_out_dt_pymts",
    "no_pymts", "no_lates_6_mth", "no_lates_12_mth", "no_lates_24_mth",
}


def read_csv(path: Path) -> list[dict[str, str]]:
    """Entrada: CSV con encabezado; salida: filas como diccionarios de texto."""
    with path.open(newline="", encoding="utf-8") as source:
        return list(csv.DictReader(source))


class DatapullInputTests(unittest.TestCase):
    """Comprueba 15 créditos útiles por fuente, sin certificar el modelo."""

    @classmethod
    def setUpClass(cls) -> None:
        """Lee una vez ambos CSV y el documento Datapull."""
        cls.inputs = {name: read_csv(DATA / filename) for name, filename in DATASETS.items()}
        cls.documentation = (PROJECT / "notebook" / "07_datapull_online.md").read_text(encoding="utf-8")

    def test_rows_keys_and_cutoff(self) -> None:
        """Cada fuente tiene 15 créditos, una llave textual y corte 2021-12."""
        for component, rows in self.inputs.items():
            with self.subTest(component=component):
                self.assertEqual(len(rows), 15)
                self.assertEqual(
                    {(row["id_ref"], row["id_seq"]) for row in rows},
                    {("202112317990049362", "73763953")},
                )
                self.assertEqual({row["vintage"] for row in rows}, {"2021-12-01"})
                self.assertEqual({row["mis_date"] for row in rows}, {"2021-12-01"})

    def test_required_fields_and_numeric_values(self) -> None:
        """Los campos canónicos existen y los importes/contadores son numéricos."""
        for component, rows in self.inputs.items():
            with self.subTest(component=component):
                self.assertEqual(set(rows[0]), REQUIRED_FIELDS)
                for row in rows:
                    for field in NUMERIC_FIELDS:
                        self.assertGreaterEqual(float(row[field]), 0.0, field)
                    self.assertGreater(float(row["no_pymts"]), 0.0)

    def test_histories_cover_selected_rules(self) -> None:
        """Hay 24 posiciones, rachas 1/2/4/7, especiales y categorías requeridas."""
        for component, rows in self.inputs.items():
            with self.subTest(component=component):
                self.assertTrue(all(len(row["pymts_hist"]) == 24 for row in rows))
                self.assertTrue(any(
                    row["id_con"] in {"AU", "AL"} and "1" * 9 in row["pymts_hist"]
                    for row in rows
                ))
                self.assertTrue(any(row["id_con"] == "PL" for row in rows))
                self.assertTrue(any(row["id_con"] == "CT" for row in rows))
                self.assertTrue(any(
                    row["id_con"] == "CC" and row["typ_cr"] == "R" and "222" in row["pymts_hist"]
                    for row in rows
                ))
                joined = "".join(row["pymts_hist"] for row in rows)
                self.assertIn("4444", joined)
                self.assertIn("777", joined)
                self.assertTrue(set(joined) >= {"X", "D", "U", "R"})

    def test_generator_reproduces_csv(self) -> None:
        """El generador checked-in reproduce exactamente ambos archivos."""
        for component, filename in DATASETS.items():
            with self.subTest(component=component):
                generated = [
                    {field: str(value) for field, value in row.items()}
                    for row in datapull_rows(component)
                ]
                self.assertEqual(read_csv(DATA / filename), generated)

    def test_documented_variables_match_catalogs(self) -> None:
        """Las tablas PFAEs/ACC contienen exactamente las 14 variables Datapull."""
        sections = {
            "pfae": self.documentation.split("### PFAEs (10)", 1)[1].split("### Accionistas (4)", 1)[0],
            "accionistas": self.documentation.split("### Accionistas (4)", 1)[1].split("## Problemas", 1)[0],
        }
        total = set()
        for component, section in sections.items():
            catalog = read_csv(PROJECT / "model_var_reference" / f"{component}_componente.csv")
            expected = {row["vars"].lower() for row in catalog if row["proceso"].strip().upper() == "DATAPULL"}
            documented = set(re.findall(r"^\| `([^`]+)` \|", section, flags=re.MULTILINE))
            with self.subTest(component=component):
                self.assertEqual(documented, expected)
            total.update(documented)
        self.assertEqual(len(total), 14)


if __name__ == "__main__":
    unittest.main()
