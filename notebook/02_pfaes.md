# PFAEs online

## Variables Datapull

Además de las 16 variables SAS descritas abajo, PFAEs tiene 10 variables Datapull: `sdo_venc_cliente`, `sdo_moroso_cliente_banamex`, `pct_outp_cliente_no_banamex`, `total_max_mop_full`, `total_rmx_streak_4m`, `total_rmx_streak_7m`, `automovil_min_rchp_1m`, `pfae_min_rchp_1m`, `tdc_rev_max_rchp_2m` y `automovil_max_rch_1m_9c`. Su flujo Python/PySpark, fórmulas, insumos, salidas y riesgos están en `07_datapull_online.md`. Las funciones explicativas `calculate_*` están en `api_reference/datapull_pfaes.py`, deliberadamente separadas de las variables SAS de `api_reference/pfae.py`.

## Archivos revisados y flujo SAS

Los pasos numerados están en `datapull/sas_codes_text/pfaes/variables_tl_pfaes_online`.

| Etapa | Insumos | Salida |
|---|---|---|
| `00_config.sas` | Rutas RFT, Teradata | Librerías `RFT`, `CI_NS`, `CI_S` |
| `01_tipo_cambio.sas` | `cat_tipo_cambio_banxico.xlsx`, hojas `USD`, `UDI` | `TIPO_CAMBIO_USD_MES`, `TIPO_CAMBIO_UDI_MES` |
| `02_fix...extraction.sas` | `RFT.KAIZEN_PFAE_INTL_KEYS` (`TL=1`) | `TTD_PFAES_NODUP`, duplicados aparte |
| Extracción TL | Pivote + `CI_S.INT_IBC_TL_PYME` | `_TLKEYS_`, left join `ID_REF` / `ID_SEQ_HIST=ID_SEQ` |
| Moneda | `_TLKEYS_` + tablas mensuales | `_TLKEYS_1`, `_TLKEYS_2` |
| `03_fix...cat.sas` | `_TLKEYS_2` | `_TLPREP_`, un registro por crédito admitido |
| `04_fix...cat.sas` | Macro | `SQLRatio` para SQL |
| `05_fix...macro_features.sas` | `_TLPREP_` | `VARS_TL`, agrupado `ID_REF,ID_SEQ` |
| `06_fix...union.sas` | `RDM.KAIZEN_TTD_FINAL_VF1`, pivote, `VARS_TL` | `KAIZEN_VARS_TL_PFAE_TU_CC_TTD` |
| `iq_pfaes.sas` | Pivote `IQ=1`, `CI_S.INT_IBC_IQ_PYME` | `KAIZEN_VARS_IQ_PFAE`, luego unión con TTD |

`07_tl.txt` identifica TL como TransUnion + Círculo de Crédito. El comentario de salida reporta 18,259 filas y 20 columnas para el universo histórico; una solicitud online debe producir una fila por llave.

## Configuración hardcodeada

- `RFT=/users3/risk/rkcards/cards_s/RFT`.
- Excel: `/users3/risk/score/RDM_M/cat_tipo_cambio_banxico.xlsx`.
- Teradata `EDMMEXP`; bases `P_MX_CB_EDM_V_C` y `P_MX_CB_EDM_V_I`; credenciales enmascaradas.
- Filtro de universo `TL=1`; filtro de crédito `TYP in ('0','1')`.
- `LAMBDA=0.05`; 24 posiciones de historial; umbral de alta utilización no aparece en PFAEs.
- Redondeo de tipos de cambio a `0.00001` y agregación al primer día del mes.
- IQ: universo `IQ=1`, `TYP_CON IN ('MI','UK')`, cortes de 91/181 días y >3/<=9 meses calendario.

## Moneda

Se calcula promedio mensual por separado para USD y UDI, excluyendo valores faltantes. El left join se hace por mes de `DT_RPT`. Para `ID_CCY='US'` se multiplica por USD; para `'UD'`, por UDI: `AMT_MAX_CR`, `AMT_CR_LMT`, `AMT_PYMT`, `AMT_OUT_DT_REMN`, `AMT_PYMT_MN`, `AMT_CURR_REMN`. Otras monedas no se alteran.

## Preparación TL confirmada

1. Conservar solo `TYP='0'` o `'1'`; excluir `ID_OBSVN` AD/SC/FN/LS y cancelación anterior a apertura.
2. `ABIERTA` depende de `DT_CANC` faltante; `MESES_REPORTE=INTCK(MONTH,DT_RPT,MIS_DATE)`.
3. Coalesce a cero en saldo actual, crédito máximo, límite y vencido.
4. `MAXLINEA`, `MAXSDO`, `MAXSDOVEN`, `F_SDOVEN` y `UTILIZACION` según `calc_ratio100e`.
5. Historial a 24 meses con X; MOP y atrasos acumulados a 3/6/12/18/24.
6. `DEL_LW=MOP/i`; `DEL_EW=exp(-0.05*(i-1))*MOP`; las medias de 12/18/24 usan suma de no faltantes dividida entre el conteo acumulado de MOP positivos.
7. `INCATR` incrementa cuando el MOP previo es mayor que el actual y el actual >0; `NOINCATR12M` captura el acumulado a 12.
8. Banderas de revolvente, Amex, nómina, hipoteca, auto, TDC, personal, servicios, otros, crediticio y amortizable. `Secure` es Sec/UnS/Oth; se añade `Bmx0/1` para formar `CTradeAmo`, `CTradeHip`, `CTradeSec`.

## Variables finales TL confirmadas en `05`

| Variable | Agregación por solicitud |
|---|---|
| `APCTSDOVLIN_HIP0` | SQLRatio: MAXSDO vencido no hipotecario abierto / MAXLINEA abierta |
| `MEANNOATR6M_A` | media NOATR6M, abiertas |
| `AUTIL_REV1` | SQLRatio MAXSDO / MAXLINEA, revolventes abiertas |
| `MEAN_DEL_EW_24M_REV1` | media DEL_EW_24M, revolventes |
| `APROUTI_SER0` | media utilización, no servicios abiertas |
| `MEAN_DEL_LW_12M_TRAHip0Bmx0` | media DEL_LW_12M en `CTradeHip=Hip0Bmx0` |
| `APROUTI_AUTO` | media utilización, no auto abiertas |
| `MEAN_DEL_EW_18M_REV1` | media DEL_EW_18M, revolventes |
| `PROUTI_TRASUnSBmx1` | media utilización, `CTradeSec=SUnSBmx1` |
| `MEAN_DEL_EW_24M_CRE1` | media DEL_EW_24M, crediticio |
| `PCTCTASINCAT12M_OTR0_A` | SQLRatio cuentas abiertas no OTR con NOINCATR12M>0 / abiertas no OTR |
| `APROUTI_TRAAmo0Bmx1` | media utilización abierta en `CTradeAmo=Amo0Bmx1` |
| `MEAN_DEL_EW_24M_TRASUnSBmx1` | media DEL_EW_24M en `CTradeSec=SUnSBmx1` |

Las 13 funciones equivalentes están en `api_reference/pfae.py`; reciben créditos y, opcionalmente, la tabla de moneda.

## Variables IQ confirmadas en `iq_pfaes.sas`

La pivote `RFT.KAIZEN_PFAE_INTL_KEYS` se filtra con `IQ=1` y se deduplica por `ID_REF,ID_SEQ_HIST`. Después se hace left join a `CI_S.INT_IBC_IQ_PYME` por `ID_REF` y `ID_SEQ_HIST=ID_SEQ`. La fecha de cada evento es `DT_RQST_BUR` y el corte es `MIS_DATE`.

| Variable | Regla por fila antes de SUM |
|---|---|
| `No_Consult91d_CONMIUK` | `Dias_Consulta <= 91` y `TYP_CON IN ('MI','UK')` |
| `No_ConsDe4a9m` | `Meses_Consulta > 3` y `<= 9`; no filtra `TYP_CON` |
| `No_Consult181d_CONMIUK` | `Dias_Consulta <= 181` y `TYP_CON IN ('MI','UK')` |

`Dias_Consulta=INTCK('Days',DT_RQST_BUR,MIS_DATE)`. No hay condición `>=0`, por lo que una fecha posterior al corte produce antigüedad negativa y también cuenta en 91/181. `Meses_Consulta=INTCK('Month',...)` cuenta cambios de mes calendario, independientemente del día. Fechas faltantes no cuentan.

La salida se agrupa por `LLAVE_SISTEMA,ID_REF,ID_SEQ` y cuenta filas, no folios distintos. Solo se deduplica la pivote antes del join; no se deduplican consultas. Python recibe esta tabla como `rows_3`, separada de TL, y aplica internamente `TYP_CON` cuando corresponde.

El SAS incluye una validación contra `RFT.KAIZEN_VARS_IQ_PFAE` y después une las variables con la TTD. Para API se necesita una instantánea consistente de consultas y un `MIS_DATE` explícito; agregar una cota inferior o deduplicar folios sería una diferencia funcional.

## Salida y unión final

Primero se deduplica `KAIZEN_TTD_FINAL_VF1` por `NUMCLIENTE,MES_INFO`; se añade `ID_REF,ID_SEQ_HIST,TL` mediante `LLAVE_SISTEMA` y se filtra TL=1. Después se hace left join con `VARS_TL` por `ID_REF,ID_SEQ_HIST=ID_SEQ`. En API no es necesario producir etiquetas de entrenamiento (`MES_INFO`, etc.) para inferencia, pero sí mantener la llave y el orden de variables del artefacto.
