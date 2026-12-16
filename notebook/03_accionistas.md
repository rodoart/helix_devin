# Accionistas online

## Variables Datapull

Además de las 26 variables SAS descritas abajo, Accionistas tiene cuatro variables Datapull: `total_mx_streak_2m`, `sdo_moroso_cliente`, `personal_min_view` y `total_rchp_2m`. Su flujo Python/PySpark, fórmulas, insumos, salidas y riesgos están en `07_datapull_online.md`. Las funciones explicativas `calculate_*` están en `api_reference/datapull_acc.py`, separadas de las variables SAS de `api_reference/accionistas.py`. Para `total_mx_streak_2m`, ACC ya conserva los conteos con `include_num != 1`; la copia PFAEs todavía tiene la condición anterior, aunque esa variable no pertenece a su catálogo final. `total_rchp_2m` se entrega truncado hacia cero a tres decimales, reproduciendo `df_truncate`.

## Normalización de llaves y capa de participación

Las reglas originales de SAS y Datapull se calculan a nivel **`id_ref,id_seq`**, no sólo por `id_ref`. La nueva implementación de esta capa posterior está en `api_reference/accionistas_participacion.py`; no cambia ninguna de las funciones `calculate_*` originales.

### Identificadores aceptados

La fuente puede entregar `app_id=20251201990615689_56262154`, ese mismo valor en `id_ref`, o los campos separados. También se acepta la secuencia en notación científica, por ejemplo `20251201990615689_5.6262154E7`. `normalize_app_id` la convierte con `Decimal` a `('20251201990615689', '56262154')`; `build_app_id` genera el identificador combinado canónico y `normalise_accionistas_rows` crea copias con `id_ref`, `id_seq` y `app_id` normalizados. Para SAS se acepta también `id_seq_hist`.

No se debe pasar un `id_ref` combinado directamente a `datapull_acc.calculate_all`: primero hay que separarlo, porque esa función espera los créditos de una sola combinación `id_ref,id_seq`. Los identificadores deben transportarse como texto o enteros exactos; si otro sistema ya los convirtió a un `float` que perdió dígitos, no es posible recuperarlos.

### Cálculo y nivel de salida

Cada fila de entrada debe incluir `provicional_participacion`. El valor está en escala de porcentaje (`1.5`, `15`, `100`), se exige una participación única por `id_ref,id_seq` y se valida que sea numérica y esté entre 0 y 100. La capa ejecuta este orden:

1. Normalizar y agrupar los créditos por `id_ref,id_seq`.
2. Calcular por separado las 26 SAS de cada secuencia o las 4 Datapull de cada secuencia.
3. Agrupar las **variables finales ya calculadas** por `id_ref` y obtener, para cada variable:

   `SUM(var_final_seq * provicional_participacion / 100)` sobre todas las secuencias de esa referencia.

La salida es `{id_ref: {variable_final: valor_ponderado}}`. Por tanto, esta ponderación está a nivel **cliente/referencia después de las features por solicitud**; no es una agregación de créditos, un join entre SAS y Datapull ni una etapa del pipeline original. No se vuelve a truncar, no se alteran códigos negativos especiales y `NaN` se propaga como faltante. Las participaciones no se normalizan para sumar 100: cualquier suma distinta debe revisarse como regla/dato de negocio.

```python
from api_reference.accionistas_participacion import (
    calculate_all_con_participacion,
    calculate_datapull_con_participacion,
    calculate_sas_con_participacion,
)

sas_por_ref = calculate_sas_con_participacion(rows_sas, tipos_cambio)
datapull_por_ref = calculate_datapull_con_participacion(rows_datapull_acc)
las_30_por_ref = calculate_all_con_participacion(
    rows_sas, rows_datapull_acc, tipos_cambio
)
```

La función combinada exige que SAS y Datapull cubran los mismos `id_ref` y devuelve 30 variables por referencia. `api_reference/test_accionistas_participacion.py` comprueba la notación científica, los formatos separado/combinado, la fórmula manual, el aislamiento entre secuencias, la ausencia de mutaciones y las participaciones inválidas.

## Archivos y flujo SAS

La ruta es `datapull/sas_codes_text/shareholder/variables_tl_accionistas_online`.

| Etapa | Insumos | Salida |
|---|---|---|
| `00_parametros.sas` + `01_tipo_cambio.sas` | RFT, Teradata, Excel USD/UDI | Librerías y tablas mensuales de moneda |
| `02_fix...extraction.sas` | `RDM.KAIZEN_TTD_ACCIONISTAS`, `TL=1` | `TTD_ACC_NODUP` y duplicados |
| Extracción | Pivote + `CI_S.INT_IBC_TL_PYME` | `_TLKEYS_`, left join `ID_REF` / `ID_SEQ_HIST=ID_SEQ` |
| Moneda | `_TLKEYS_` + USD/UDI mensual | `_TLKEYS_1`, `_TLKEYS_2` |
| `03_fix...prep.sas` | `_TLKEYS_2` | `_TLPREP_` |
| `04_fix...cat.sas` | Macro SQLRatio | Ratios con códigos especiales |
| `05_fix...macro_features.sas` | `_TLPREP_` | `VARS_TL` agrupado `ID_REF,ID_SEQ` |
| `06_union.sas` | `RDM.VAR_KAIZEN_TL_ACCIONISTAS`, TTD, tabla final | `VARS_KAIZEN_TL_ACC` |

La preparación es similar a PFAEs pero no filtra `TYP`, agrega antigüedad, más métricas y más etiquetas de producto.

## Parámetros hardcodeados

- Mismos hosts, bases, Excel y credenciales enmascaradas descritos en PFAEs.
- `LAMBDA=0.05`; historial 24 meses; cortes MOP a 3/6/9/12/18/24.
- Aperturas a 6/9/12 meses; utilización alta en 0.8; MOP actual >=2 y >=8 para conteos específicos.
- Códigos excluidos AD/SC/FN/LS; listas de producto y otorgante escritas literalmente.
- `VARS_KAIZEN_TL_ACC (COMPRESS=NO)` como salida física final.

## Preparación específica

Además de conversión, saldos, historial y ratios comunes:

1. `MESES_APERT` continuo entre `DT_OPEN` y `MIS_DATE`; indicadores 6/9/12 solo con antigüedad positiva.
2. `IND_CURR_MOP`: se eliminan U/R del texto original y se convierte a número.
3. Se calculan `MAXMOP`, `MINMOP`, `MEAN_MOP`, `NOATR`, `NOINCATR`, `NODECATR`, `NOMOP1` y porcentajes MOP1 por ventana.
4. `MOP_POB` acumula MOP >=1; `PCTMOP1=NOMOP1/MOP_POB`. Las variantes `_ACID` incluyen el MOP actual en su numerador/denominador, aunque no se usan en las variables finales compartidas.
5. `DEL_ST=MOP`, `DEL_LW=MOP/i`, `DEL_EW=exp(-0.05*(i-1))*MOP`. Se calculan medias y máximos por ventana.
6. Se generan banderas de incrementos sin MOP alto, pero las finales usan `F_INCATR..._MOP2M`; las de MOP1 están comentadas.
7. `F_REVOLVENTE=max(F_REV,F_AMX,F_TDC)` alimenta `CTradeRev2`. También se generan `CTradeCre`, `CTradePer`, `CTradeSer`, entre otras etiquetas.
8. Las banderas MCA de fraude/mora/dirty y varios contadores no aparecen en las 26 variables SAS seleccionadas; no son necesarios para esta entrega.

## Variables finales confirmadas en `05`

| Variable | Regla |
|---|---|
| `apctctas_uti80mas` | SQLRatio abiertas con utilización >=0.8 / abiertas |
| `tctasabu12mtraamo0bmx0` | suma apertura 12M en `Amo0Bmx0` |
| `asummxsdov_hip0` | suma MAXSDO no hipotecario abierto vencido |
| `maxuti_trasunsbmx0` | máximo utilización en `SUnSBmx0` |
| `ctsincat9m_trarev1bmx0_a` | cuentas abiertas `Rev1Bmx0` con NOINCATR9M>0 |
| `ctas_mop_punt2mastraamo1bmx0` | cuentas MOP actual >=2 en `Amo1Bmx0` |
| `apctsdovlin_traser0bmx0` | SQLRatio MAXSDO vencido abierto `Ser0Bmx0` / MAXLINEA abierta |
| `pctctas_mopp2mascre1` | SQLRatio crediticio MOP actual >=2 / crediticio |
| `aprouti_trasunsbmx1` | media utilización abierta `SUnSBmx1` |
| `tctasabu6mamo0` | suma apertura 6M si no amortizable |
| `max_del_st_18m_tracre1bmx1` | máximo MAX_DEL_ST_18M en `Cre1Bmx1` |
| `prouti_hip0` | media utilización no hipotecario |
| `mean_del_st_12m_traser0bmx1` | media MEAN_DEL_ST_12M en `Ser0Bmx1` |
| `amaxuti_trasunsbmx0` | máximo utilización abierta `SUnSBmx0` |
| `prolinea_per0` | media MAXLINEA no personal |
| `aprolinea_per0` | media MAXLINEA no personal abierta |
| `tctasabu9mper0` | suma apertura 9M no personal |
| `csumlinea_tracre0bmx0` | suma MAXLINEA cerrada `Cre0Bmx0`, ELSE faltante |
| `mean_del_lw_18m_per0` | media MEAN_DEL_LW_18M no personal |
| `aprouti_traamo0bmx0` | media utilización abierta `Amo0Bmx0` |
| `ctas_mop_punt8mastraamo0bmx0` | cuentas MOP actual >=8 en `Amo0Bmx0` |
| `maxuti_trarv21bmx0` | máximo utilización en `Rv21Bmx0` |
| `max_del_ew_24m_traamo1bmx0` | máximo MAX_DEL_EW_24M en `Amo1Bmx0` |

## Variables SAS sin agregación final compartida

Las funciones existen para completar la cobertura, pero sus fórmulas son hipótesis:

| Variable | Hipótesis implementada | Validación necesaria |
|---|---|---|
| `pctctasven_u13_24m_t` | SQLRatio de vencidas entre créditos reportados hace 13–24 meses / total en esa ventana | Significado real de `U13`, campo de antigüedad y universo |
| `pctctas_pctmop1_6m_1006m` | SQLRatio de cuentas con PCTMOP1_6M=1 / todas | Condición exacta de `1006m` y denominador |
| `meannoatr12m_t` | media NOATR12M en todas las cuentas | Filtro y tratamiento de faltantes |

Estas hipótesis no deben promoverse a producción sin el SQL original o resultados de reconciliación.

## Unión final y consideraciones API

`VAR_KAIZEN_TL` cambia `ID_SEQ` a `ID_SEQ_HIST`, añade `FLAG_TL=1` y hace merge con TTD por llave. Luego se agregan `MES_INFO`, `NUMCLIENTE`, `BOOK_INTERNO_NEW`, `BAD_FLAG` mediante `LLAVE_SISTEMA`. El bloque alternativo posterior está comentado y no debe ejecutarse.

Para inferencia, basta la tabla agregada de variables; las etiquetas de malo y book pertenecen al armado/evaluación histórica. Evitar devolver esas etiquetas como si fueran insumos disponibles online.
