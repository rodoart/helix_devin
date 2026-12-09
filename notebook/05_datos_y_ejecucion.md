# Datos sintéticos y ejecución

## Archivos

Todos los registros son artificiales. Cada archivo principal contiene 15 filas para la misma llave `202112317990049362 / 73763953`, cuyo prefijo de `id_ref` corresponde a `2021-12-31`.

| CSV | Filas | Propósito |
|---|---:|---|
| `api_reference/sample_data/dnb_input.csv` | 15 | Créditos DnB, saldos por buckets, plazos, otorgantes y MOP |
| `api_reference/sample_data/pfae_input.csv` | 15 | Créditos TL; incluye un `TYP=2` que PFAEs excluye |
| `api_reference/sample_data/accionistas_input.csv` | 15 | Créditos TL para las reglas ampliadas de accionistas |
| `api_reference/sample_data/tipos_cambio.csv` | 15 | Un promedio USD y UDI por mes |
| `api_reference/sample_data/iq_consultas_input.csv` | 15 | Consultas CONMIUK con distintas antigüedades |

Los ejemplos incorporan cuentas abiertas/cerradas, aperturas recientes/antiguas, observaciones excluidas, moneda MX/US/UD, productos distintos y saldos vencidos. No constituyen una distribución representativa ni sirven para evaluar desempeño del score.

## Regenerar y ejecutar

Desde la raíz del proyecto, con Python 3.10 o posterior:

```bash
python -m api_reference.simulate_inputs
python -m api_reference.run_examples
```

El segundo comando imprime un diccionario con 26 resultados DnB, 16 PFAEs y 26 accionistas. Los `NaN` mostrados por Python representan faltantes SAS; deben transformarse a `null` al serializar una respuesta JSON estricta.

## Pruebas y salidas esperadas

`api_reference/sample_data/expected_output.json` contiene la salida esperada de los ejemplos Python para los cinco CSV. Usa `null` donde la implementación devuelve `NaN`. Es un **baseline de regresión de este código**, no una salida obtenida de SAS ni una certificación de equivalencia con producción; los supuestos pendientes se detallan en `06_faltantes_pfae_dnb.md`.

Ejecutar las pruebas desde la raíz:

```bash
python -m unittest api_reference.test_examples -v
```

El módulo `api_reference/test_examples.py` lee los CSV reales, ejecuta las tres cadenas y comprueba las 68 salidas con tolerancia numérica. También verifica 15 registros por CSV, una sola llave por solicitud, cobertura contra `model_var_reference`, filtros TL (13 créditos PFAEs y 14 accionistas) y códigos especiales/truncamiento de `SQLRatio`.

Si una regla confirmada cambia, hay que actualizar deliberadamente la implementación y el baseline. Si cambian los CSV generados, se debe recalcular el JSON y revisar cada diferencia; no se debe regenerar automáticamente durante las pruebas.

## Esquema de las entradas principales

DnB utiliza directamente `HIST`, adaptado a `PYMTS_HIST`; fechas `DT_OPEN`, `DT_CLO`, `DT_UPD`; `MIS_DATE`; buckets `DAYS_29`, `DAYS_59`, `DAYS_89`, `DAYS_119`, `DAYS_179`, `MORE_180_DAYS`; `CURR`, `TERM`, `GRNTOR_TYP` y `CR_TYP`. Para las agregaciones inferidas se añaden `INIT_BAL` y `CR_LIM`, cuyos nombres reales deben confirmarse.

TL utiliza las llaves, `TYP`, `TYP_CR`, `ID_CON`, `NM_GRNTOR`, `ID_OBSVN`, `IND_CURR_MOP`, `DT_OPEN`, `DT_CANC`, `DT_RPT`, `MIS_DATE`, `ID_CCY`, `PYMTS_HIST` y los importes `AMT_MAX_CR`, `AMT_CR_LMT`, `AMT_PYMT`, `AMT_OUT_DT_REMN`, `AMT_PYMT_MN`, `AMT_CURR_REMN`.

IQ usa `FECHA_CONSULTA`, `MIS_DATE` (o el prefijo de `ID_REF`) y se presupone previamente filtrado a `CONMIUK`. `FOLIO_CONSULTA` es solo ilustrativo: no se deduplica porque la regla original no está disponible.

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
from api_reference import accionistas, dnb, pfae

vars_dnb = dnb.calculate_all(dnb_rows)
vars_pfae = pfae.calculate_all(tl_rows, tipos_cambio, consultas_iq)
vars_acc = accionistas.calculate_all(tl_rows_acc, tipos_cambio)
```

El código es deliberadamente explícito para que el equipo de API lo traduzca a cualquier lenguaje. No es una librería productiva optimizada ni un cliente de bases de datos.
