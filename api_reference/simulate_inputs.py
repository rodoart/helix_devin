"""Genera cinco CSV sintéticos de 15 filas para recorrer las reglas SAS.

Entrada: no requiere archivos; ``generate`` recibe un directorio de destino.
Salida: escribe dnb_input, pfae_input, accionistas_input, tipos_cambio e
iq_consultas_input. Los datos no provienen de clientes ni validan desempeño.
Uso desde la raíz: ``python -m api_reference.simulate_inputs``.
"""

from __future__ import annotations

import csv
from datetime import date, timedelta
from pathlib import Path

ID_REF = "202112317990049362"
ID_SEQ = "73763953"
INQUIRY_DATE = date(2021, 12, 31)
HISTORY = "001012003000111002001012"


def _base(index: int) -> dict:
    return {
        "ID_REF": ID_REF,
        "ID_SEQ": ID_SEQ,
        "MIS_DATE": INQUIRY_DATE.isoformat(),
        "LLAVE_SISTEMA": f"SINTETICO-{index:02d}",
    }


def dnb_rows() -> list[dict]:
    """Salida: 15 créditos DnB sintéticos de una misma solicitud."""
    grantors = ["BANAMEX", "BANCO", "SIC CC Financiera", "BANAMEX", "OTRAS FINANCIERAS"]
    credit_types = [6280, 1300, 1380, 1303, 2303, 1304, 6105, 1305, 6250, 1308, 6280, 1317, 1380, 1320, 6260]
    rows = []
    for index in range(15):
        row = _base(index + 1)
        opening = date(2020 + index % 2, (index % 12) + 1, 15) if index >= 10 else date(1995 + index, (index % 12) + 1, 15)
        row.update({
            "DT_OPEN": opening.strftime("%d%m%Y"),
            "DT_CLO": date(2021, 11, 15).strftime("%d%m%Y") if index in {4, 9, 14} else "",
            "DT_UPD": ["202112", "202111", "202010", "202109"][index % 4],
            "HIST": HISTORY[index % 6:] + HISTORY[:index % 6],
            "CURR": 10000 + index * 7250,
            "DAYS_29": 500 * (index % 4),
            "DAYS_59": 700 if index % 5 == 0 else 0,
            "DAYS_89": 1200 if index % 6 == 0 else 0,
            "DAYS_119": 0,
            "DAYS_179": 900 if index % 7 == 0 else 0,
            "MORE_180_DAYS": 2500 if index in {6, 12} else 0,
            "TERM": [180, 365, 720, 1080][index % 4],
            "GRNTOR_TYP": grantors[index % len(grantors)],
            "CR_TYP": credit_types[index],
            "INIT_BAL": 50000 + index * 125000,
            "CR_LIM": 80000 + index * 100000,
        })
        rows.append(row)
    return rows


def tl_rows(component: str) -> list[dict]:
    """Entrada: ``pfaes`` o ``accionistas``; salida: 15 créditos TL sintéticos."""
    products = [
        ("R", "CC", "BANAMEX"), ("I", "PL", "BANCO"),
        ("M", "RE", "BANAMEX"), ("I", "AU", "AUTOMOTRIZ"),
        ("I", "PN", "BANCO"), ("O", "CC", "CIA Q OTORGA"),
        ("I", "CL", "SERVICIOS"), ("R", "PL", "BANCO"),
        ("I", "HI", "FINANCIERA"), ("O", "PS", "COMUNICACIONES"),
        ("R", "CL", "BANAMEX"), ("I", "XX", "TIENDA COMERCIAL"),
        ("I", "AU", "BANCO"), ("R", "MI", "SERVICIOS"),
        ("I", "LS", "BANAMEX"),
    ]
    rows = []
    for index, (typ_cr, id_con, grantor) in enumerate(products):
        row = _base(index + 1)
        opening = date(2015 + index % 7, index % 12 + 1, 10)
        report = date(2021, 12 - index % 12, 1)
        row.update({
            "TYP": "2" if component == "pfaes" and index == 14 else str(index % 2),
            "TYP_CR": typ_cr,
            "ID_CON": id_con,
            "NM_GRNTOR": grantor,
            "ID_OBSVN": "AD" if index == 13 else "",
            "IND_CURR_MOP": str(index % 10),
            "IND_HIST_MOP": str(index % 5),
            "DT_OPEN": opening.isoformat(),
            "DT_CANC": "2021-11-01" if index in {7, 11} else "",
            "DT_RPT": report.isoformat(),
            "DT_BUR_UPD": report.isoformat(),
            "ID_CCY": ["MX", "US", "UD", "MX"][index % 4],
            "AMT_MAX_CR": 100000 + index * 50000,
            "AMT_CR_LMT": 120000 + index * 45000,
            "AMT_PYMT": 1000 + index * 100,
            "AMT_OUT_DT_REMN": 0 if index % 3 else 2500 + index * 1000,
            "AMT_PYMT_MN": 800 + index * 100,
            "AMT_CURR_REMN": 50000 + index * 20000,
            "PYMTS_HIST": HISTORY[index % 5:] + HISTORY[:index % 5],
        })
        rows.append(row)
    return rows


def exchange_rows() -> list[dict]:
    """Salida: 15 observaciones mensuales sintéticas de tipos USD y UDI."""
    rows = []
    for index in range(15):
        year = 2020 + (9 + index) // 12
        month = (9 + index) % 12 + 1
        rows.append({
            "FECHA": date(year, month, 1).isoformat(),
            "TIPO_USD": 20.0 + index * 0.1,
            "TIPO_UDI": 6.5 + index * 0.05,
        })
    return rows


def consultation_rows() -> list[dict]:
    """Salida: 15 consultas IQ sintéticas con antigüedades de 5 a 900 días."""
    days = [5, 20, 45, 80, 95, 130, 175, 185, 220, 270, 320, 400, 500, 700, 900]
    return [{
        **_base(index + 1),
        "FECHA_CONSULTA": (INQUIRY_DATE - timedelta(days=age)).isoformat(),
        "FUENTE": "CONMIUK",
        "FOLIO_CONSULTA": f"IQ-SIM-{index + 1:02d}",
    } for index, age in enumerate(days)]


def write_csv(path: Path, rows: list[dict]) -> None:
    """Entrada: ruta y filas no vacías; salida: None; escribe CSV UTF-8 con encabezado."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as output:
        writer = csv.DictWriter(output, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def generate(output_directory: Path) -> None:
    """Entrada: directorio destino; salida: None; crea cinco CSV de 15 registros."""
    datasets = {
        "dnb_input.csv": dnb_rows(),
        "pfae_input.csv": tl_rows("pfaes"),
        "accionistas_input.csv": tl_rows("accionistas"),
        "tipos_cambio.csv": exchange_rows(),
        "iq_consultas_input.csv": consultation_rows(),
    }
    for filename, rows in datasets.items():
        write_csv(output_directory / filename, rows)
        print(f"{filename}: {len(rows)} registros")


if __name__ == "__main__":
    generate(Path(__file__).parent / "sample_data")
