"""Ejecuta los tres ejemplos y muestra las variables SAS resultantes.

Entrada: los cinco CSV de ``api_reference/sample_data``; no recibe argumentos.
Salida: imprime un diccionario JSON con 26 valores DnB, 16 PFAEs y 26 de
accionistas. Python puede mostrar NaN; una API debe sustituirlo por null.
Uso desde la raíz: ``python -m api_reference.run_examples``.
"""

from __future__ import annotations

import csv
import json
from pathlib import Path

from . import accionistas, dnb, pfae


def read_rows(path: Path) -> list[dict]:
    """Entrada: ruta CSV con encabezado; salida: lista de diccionarios de texto."""
    with path.open(newline="", encoding="utf-8") as source:
        return list(csv.DictReader(source))


def main() -> None:
    """Lee los CSV de ejemplo, calcula las 68 variables e imprime el resultado."""
    data = Path(__file__).parent / "sample_data"
    fx = read_rows(data / "tipos_cambio.csv")
    results = {
        "dnb": dnb.calculate_all(read_rows(data / "dnb_input.csv")),
        "pfae": pfae.calculate_all(
            read_rows(data / "pfae_input.csv"), fx,
            read_rows(data / "iq_consultas_input.csv"),
        ),
        "accionistas": accionistas.calculate_all(read_rows(data / "accionistas_input.csv"), fx),
    }
    print(json.dumps(results, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
