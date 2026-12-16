# Datos sintéticos y ejecución

## Archivos

Todos los registros son artificiales. Cada archivo principal contiene 15 filas para la misma llave `202112317990049362 / 73763953`, cuyo prefijo de `id_ref` corresponde a `2021-12-31`.

| CSV | Filas | Propósito |
|---|---:|---|
| `api_reference/sample_data/dnb_input.csv` | 15 | Créditos DnB, saldos por buckets, plazos, otorgantes y MOP |
| `api_reference/sample_data/pfae_input.csv` | 15 | Créditos TL; incluye un `TYP=2` que PFAEs excluye |
| `api_reference/sample_data/accionistas_input.csv` | 15 | Créditos TL para las reglas ampliadas de accionistas |
| `api_reference/sample_data/tipos_cambio.csv` | 15 | Un promedio USD y UDI por mes |
| `api_reference/sample_data/iq_consultas_input.csv` | 15 | Consultas MI/UK/OT con antigüedades de -10 a 900 días |
| `api_reference/sample_data/datapull_pfaes_input.csv` | 15 | Créditos canónicos para las 10 variables Datapull PFAEs |
| `api_reference/sample_data/datapull_acc_input.csv` | 15 | Créditos canónicos para las 4 variables Datapull Accionistas |

Los ejemplos incorporan cuentas abiertas/cerradas, aperturas recientes/antiguas, observaciones excluidas, moneda MX/US/UD, productos distintos y saldos vencidos. Los dos CSV Datapull usan nombres normalizados en minúsculas, incluyen historiales de 24 posiciones, rachas MOP 1/2/4/7 y categorías `tdc_rev`, `automovil`, `PFAE` y `personal`. No reproducen el esquema Hive crudo desconocido. Ninguno constituye una distribución representativa ni sirve para evaluar desempeño del score.

## Regenerar y ejecutar

Desde la raíz del proyecto, con Python 3.10 o posterior:

```bash
python -m api_reference.simulate_inputs
python -m api_reference.run_examples
```

El segundo comando imprime 82 resultados: 26 DnB SAS, 16 PFAEs SAS, 26 accionistas SAS, 10 PFAEs Datapull TL y 4 accionistas Datapull TL. Estos últimos aparecen bajo `datapull_tl_pfaes` y `datapull_tl_accionistas`. Los `NaN` mostrados por Python representan faltantes; deben transformarse a `null` al serializar una respuesta JSON estricta.

## Pruebas y salidas esperadas

`api_reference/sample_data/expected_output.json` contiene la salida esperada de los ejemplos Python para los cinco CSV SAS. Usa `null` donde la implementación devuelve `NaN`. `api_reference/sample_data/datapull_expected_output.json` contiene las 14 salidas Datapull TL para los otros dos CSV. Ambos son **baselines de regresión de este código**, no salidas obtenidas de SAS/PySpark ni certificaciones de equivalencia con producción; las tres hipótesis pendientes de Accionistas se detallan en `03_accionistas.md`.

Ejecutar las pruebas desde la raíz:

```bash
python -m unittest discover -t . -s api_reference -p 'test*.py' -v
```

El módulo `api_reference/test_examples.py` lee los cinco CSV SAS, ejecuta las tres cadenas y comprueba las 68 salidas con tolerancia numérica. También verifica 15 registros por CSV, una sola llave por solicitud, cobertura contra `model_var_reference`, filtros TL (13 créditos PFAEs y 14 accionistas), códigos `SQLRatio`, ratios DnB con `INIT_BAL`/truncamiento/`-99999`, y filtros IQ con fechas futuras.

`api_reference/test_datapull_inputs.py` valida los otros dos CSV y que `07_datapull_online.md` contenga exactamente las 14 variables Datapull de los catálogos. `api_reference/test_datapull_examples.py` ejecuta las 14 funciones individuales y `calculate_all`, contrasta `datapull_expected_output.json` y prueba rachas, alineación, relleno, faltantes y el predicado no Banamex. Ninguno ejecuta PySpark.

`api_reference/test_accionistas_participacion.py` valida la normalización exacta de `app_id` con notación científica, la separación `id_ref,id_seq`, la ponderación por `provicional_participacion` y la unión posterior de las 30 variables Accionistas por referencia. El detalle del contrato y del nivel de agregación está en `03_accionistas.md`.

Si una regla confirmada cambia, hay que actualizar deliberadamente la implementación y el baseline. Si cambian los CSV generados, se debe recalcular el JSON y revisar cada diferencia; no se debe regenerar automáticamente durante las pruebas.

## Esquema de las entradas principales

DnB utiliza directamente `HIST`, adaptado a `PYMTS_HIST`; fechas `DT_OPEN`, `DT_CLO`, `DT_UPD`; `MIS_DATE`; buckets `DAYS_29`, `DAYS_59`, `DAYS_89`, `DAYS_119`, `DAYS_179`, `MORE_180_DAYS`; `CURR`, `TERM`, `GRNTOR_TYP`, `CR_TYP` e `INIT_BAL`. El CSV conserva también `CR_LIM` porque existe en el layout, pero las variables finales transcritas no lo usan.

TL utiliza las llaves, `TYP`, `TYP_CR`, `ID_CON`, `NM_GRNTOR`, `ID_OBSVN`, `IND_CURR_MOP`, `DT_OPEN`, `DT_CANC`, `DT_RPT`, `MIS_DATE`, `ID_CCY`, `PYMTS_HIST` y los importes `AMT_MAX_CR`, `AMT_CR_LMT`, `AMT_PYMT`, `AMT_OUT_DT_REMN`, `AMT_PYMT_MN`, `AMT_CURR_REMN`.

IQ usa `DT_RQST_BUR`, `MIS_DATE` (o el prefijo de `ID_REF`) y `TYP_CON`. Los valores MI/UK alimentan los conteos de 91/181 días; OT permite comprobar el filtro y que `No_ConsDe4a9m` no lo aplica. `FOLIO_CONSULTA` es ilustrativo: el SAS cuenta filas y no lo deduplica.

Datapull usa llaves y fechas de corte/reporte, `id_con`, `typ_cr`, `nm_grntor`, `pymts_hist`, saldos/mora y contadores de pagos. El detalle de campos, casteos y diferencia frente a la tabla cruda está en `07_datapull_online.md`.

## Uso de funciones individuales

```python
from api_reference.accionistas import calculate_apctctas_uti80mas
from api_reference.pfae import calculate_autil_rev1

ratio_accionistas = calculate_apctctas_uti80mas(rows, tipos_cambio)
ratio_pfae = calculate_autil_rev1(rows, tipos_cambio)
```

`rows` es una lista de diccionarios de la misma solicitud; `tipos_cambio` es otra lista equivalente a `rows_2`. Las funciones aceptan números o cadenas numéricas y normalizan nombres de columnas a minúsculas.

Para calcular todo sin repetir preparación:

```python
from api_reference import accionistas, datapull_acc, datapull_pfaes, dnb, pfae

vars_dnb = dnb.calculate_all(dnb_rows)
vars_pfae = pfae.calculate_all(tl_rows, tipos_cambio, consultas_iq)
vars_acc = accionistas.calculate_all(tl_rows_acc, tipos_cambio)
vars_datapull_pfae = datapull_pfaes.calculate_all(datapull_pfae_rows)
vars_datapull_acc = datapull_acc.calculate_all(datapull_acc_rows)
```

Las funciones Datapull TL individuales siguen el mismo patrón, por ejemplo `datapull_pfaes.calculate_total_rmx_streak_4m(rows)` y `datapull_acc.calculate_total_mx_streak_2m(rows)`. Solo necesitan la tabla de créditos de una solicitud; no reciben tipos de cambio ni tablas adicionales.

El código es deliberadamente explícito para que el equipo de API lo traduzca a cualquier lenguaje. No es una librería productiva optimizada ni un cliente de bases de datos.
