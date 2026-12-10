"""Genera siete CSV sintéticos de 15 filas para recorrer las reglas online.

Entrada: no requiere archivos; ``generate`` recibe un directorio de destino.
Salida: escribe cinco insumos SAS y dos insumos canónicos Datapull. Los datos
no provienen de clientes ni validan desempeño o equivalencia con producción.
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


def datapull_rows(component: str) -> list[dict]:
    """Entrada: ``pfaes`` o ``acc``; salida: 15 créditos canónicos Datapull.

    Los nombres representan el esquema posterior a ``parse_vars_types``. No se
    afirma que sean las columnas físicas de la tabla Hive original.
    """
    if component not in {"pfaes", "acc"}:
        raise ValueError("component debe ser 'pfaes' o 'acc'")

    products = [
        ("R", "CC", "BANAMEX"),
        ("I", "PL", "BANCO"),
        ("I", "AU", "AUTOMOTRIZ"),
        ("I", "CT", "PFAE BANAMEX"),
        ("R", "CC", "BANCO EXTERNO"),
        ("I", "AL", "FINANCIERA SOFOM"),
        ("I", "PL", "BANAMEX"),
        ("I", "MI", "AUTOMOTRIZ SOFOM"),
        ("M", "RE", "HIPOTECA BANCO"),
        ("O", "MI", "SERVICIOS"),
        ("R", "CL", "COMUNICACIONES"),
        ("I", "MI", "MICROFINANCIERA"),
        ("I", "AF", "MUEBLERIA"),
        ("I", "PN", "BANCO NOMINA"),
        ("I", "XX", "OTRO OTORGANTE"),
    ]
    history_prefixes = [
        "1" * 9,
        "2" * 3,
        "1" * 9 + "2" * 6,
        "2" * 6 + "4" * 4,
        "2" * 6 + "0" * 4 + "7" * 3,
        "2" * 6,
        "000111222333444555666777",
        "XX0011223344556677001122",
        "DD001111",
        "UU002222",
        "2" * 6 + "RR004444",
        "0" * 24,
        "001122" * 4,
        "2" * 6 + "0" * 12 + "9" * 6,
        "2" * 9,
    ]
    rows = []
    for index, ((typ_cr, id_con, grantor), prefix) in enumerate(zip(products, history_prefixes)):
        opening = date(2010 + index % 10, index % 12 + 1, 10)
        morosity = 0 if index % 4 == 0 else 3000 + index * 750
        rows.append({
            "id_ref": ID_REF,
            "id_seq": ID_SEQ,
            "vintage": "2021-12-01",
            "mis_date": "2021-12-01",
            "dt_rcnt_pymt_hist": "2021-12-01",
            "dt_open": opening.isoformat(),
            "dt_canc": "2021-11-01" if index in {5, 10} else "",
            "pymts_hist": prefix.ljust(24, "0")[:24],
            "id_con": id_con,
            "typ_cr": typ_cr,
            "nm_grntor": grantor,
            "no_pymt_freq": "" if index % 5 == 0 else ("M" if typ_cr in {"I", "M"} else "Z"),
            "amt_curr_remn": 50000 + index * 20000,
            "amt_out_dt_remn": 0 if index % 3 == 0 else 2500 + index * 1000,
            "amt_cr_lmt": 120000 + index * 45000,
            "amt_max_cr": 100000 + index * 50000,
            "amt_pymt": 1000 + index * 100,
            "amt_morosity": morosity,
            "no_mth_lst_pymt": index % 12,
            "no_out_dt_pymts": index % 5,
            "no_pymts": 12 + index,
            "no_lates_6_mth": index % 3,
            "no_lates_12_mth": index % 5,
            "no_lates_24_mth": index % 8,
            "ind_curr_mop": str(index % 8),
            "ind_wrst_mop_24_mth": str(index % 9),
            "ind_calification": ["E", "B", "R", "N", "P", "M"][index % 6],
            "dt_morosity": "2021-10-01" if morosity else "",
            "dt_lst_pymt": "2021-12-15",
            "dt_lst_buy": "2021-12-10",
            "dt_oldest_pymt_hist": "2020-01-01",
        })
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
    """Salida: 15 consultas IQ con MI/UK/OT y antigüedades de -10 a 900 días."""
    days = [-10, 20, 45, 80, 95, 130, 175, 185, 220, 270, 320, 400, 500, 700, 900]
    return [{
        **_base(index + 1),
        "DT_RQST_BUR": (INQUIRY_DATE - timedelta(days=age)).isoformat(),
        "TYP_CON": ["MI", "UK", "OT"][index % 3],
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
    """Entrada: directorio destino; salida: None; crea siete CSV de 15 registros."""
    datasets = {
        "dnb_input.csv": dnb_rows(),
        "pfae_input.csv": tl_rows("pfaes"),
        "accionistas_input.csv": tl_rows("accionistas"),
        "tipos_cambio.csv": exchange_rows(),
        "iq_consultas_input.csv": consultation_rows(),
        "datapull_pfaes_input.csv": datapull_rows("pfaes"),
        "datapull_acc_input.csv": datapull_rows("acc"),
    }
    for filename, rows in datasets.items():
        write_csv(output_directory / filename, rows)
        print(f"{filename}: {len(rows)} registros")


if __name__ == "__main__":
    generate(Path(__file__).parent / "sample_data")
