# DnB online

## Archivos revisados

- `datapull/sas_codes_text/dnb/variables_dnb_cr_online/01_parametros.sas`
- `02_folios_dnb.sas`
- `03_bureau_prep_dnd.sas` (el nombre `dnd` se conserva de la estructura entregada)
- `04_dnb_vars.sas`
- `respuestas.txt`, en la raíz del proyecto
- `datapull/sas_codes_text/dnb/quant_splits_dict_dnb.json`
- `model_var_reference/dnb_componente.csv`

## Insumos y salidas

| Etapa | Insumo | Salida |
|---|---|---|
| Configuración | `RDM.KAIZEN_TTD_KEYS`, conexiones Hive/Teradata | `PIVOTE`, `DATA_OUT`, librerías |
| Validación | Pivote con indicadores `HD`, `EM`, `CR`, `CN` | `VALID_FOLIOS`, una fila de sumas |
| Folios | Pivote con `ID_REF` no vacío | `FOLIOS_IBC_FINAL`; duplicados en `FOLIOS_IBC_DUP` |
| Extracción | `P_MX_CB_EDM_V_C.INT_IBC_CR_PYME_TXN_D` + folios | `WORK.INT_IBC_CR_PYME_TXN_D` |
| Preparación | Créditos extraídos; `HIST` renombrado `PYMTS_HIST` | `WORK.IBC_CR_PREP` |
| Agregación total | `IBC_CR_PREP` | `VARS_CR_TOTAL`, una fila por `ID_REF,ID_SEQ` |
| Agregación por otorgante | `IBC_CR_PREP`, filtrado BNX/BCO/FINAN | `VARS_CR_BNX`, `VARS_CR_BCO`, `VARS_CR_FINAN` |
| Unión | Pivote y cuatro tablas de variables | `DATA_OUT=CFCQ.VARS_DB_CR_KAIZEN_DEP` |
| Persistencia alternativa | Tabla de variables | Copia comentada a `RDM.VARS_DB_CR_KAIZEN` |

La extracción es inner join por `ID_REF,ID_SEQ`. El sort elimina llaves repetidas de la pivote, no créditos repetidos del buró. Un comentario histórico menciona 1,600,437 filas y 47 columnas, pero no es un contrato actual.

`04_dnb_vars.sas` sí contiene la agregación final y el merge que crea `DATA_OUT`. `respuestas.txt` confirma que `INIT_BAL` y `CR_LIM` ya existen en el layout `INT_IBC_CR_PYME_TXN_D`; no necesitan derivarse en el prep. Las funciones de `api_reference/dnb.py` siguen esas reglas, aunque la equivalencia productiva aún requiere una reconciliación con salidas SAS.

## Parámetros y configuración hardcodeada

- `LAMBDA=0.05`, declarado pero no utilizado en el SAS DnB entregado.
- Ventanas MOP totales 3/6/9/12 meses y por otorgante 6/9/12; NOATR abierto a 6 meses.
- Aperturas a 12/18 meses, plazo largo >365 días y otorgantes BNX/BCO/FINAN.
- Ratios DnB truncados con `INT(ratio*10000)/10000`; denominador revolvente `INIT_BAL`.
- Imputación `-99999` para denominador cero/faltante indicada en `respuestas.txt`; la etapa física de imputación no aparece en `04_dnb_vars.sas`.
- `PIVOTE=RDM.KAIZEN_TTD_KEYS`.
- `DATA_OUT=CFCQ.VARS_DB_CR_KAIZEN_DEP`.
- Hive: host `bigdataplatform-gcg-prod.lac.nsroot.net`, puerto 10000, SSL, principal Kerberos, `HDFS_TEMPDIR=/user/cc48846/`, `DBMAX_TEXT=200`, `sub_char=QUESTIONMARK`.
- Teradata: servidor `EDMMEXP`; bases `P_MX_CB_EDM_V_C` e `P_MX_CB_EDM_V_I`.
- RDM: `/users3/risk/score/RDM_M`.
- Credenciales enmascaradas en la fuente. Deben externalizarse; host, rutas y tamaños también son configuración de despliegue.

## Preparación por crédito

1. **Fechas:** `IQ_DATE=MIS_DATE`; `DT_OPEN` se interpreta `ddmmyy8`; `DT_CLO` igual; `DT_UPD` se interpreta `yymmn6` y se lleva al inicio de mes como `DT_RPT`.
2. **Apertura:** falta `DT_CIERRE` ⇒ `ABIERTA=1`. `MESES_APERT` usa conteo continuo de meses; `MESES_REPORTE` usa límites de calendario.
3. **Ventanas:** indicadores de apertura a 12 y 18 meses si `0 < MESES_APERT <= ventana`.
4. **Saldos:** vencido = suma de `DAYS_29`, `DAYS_59`, `DAYS_89`, `DAYS_119`, `DAYS_179`, `MORE_180_DAYS`; total = `CURR` + esos buckets. La función SAS `SUM` ignora faltantes.
5. **Plazo:** `TERM > 365` ⇒ `FLAG_LP=1`; en otro caso cero.
6. **Otorgante:** Banamex ⇒ `BNX`; banco ⇒ `BCO`; financiera/microfinanciera ⇒ `FINAN`. El resto queda sin categoría asignada.
7. **Tipo:** revolvente para `CR_TYP` 6280, 1380, 2303, 6105, 6250; simple para 1300, 1303, 1304, 1305, 1308, 1317, 1320, 1321, 1322, 1323, 1324, 1350, 3231, 6260, 6270. No hay `ELSE`, por lo que otros tipos no recogen bandera explícita.
8. **Historial:** se desplaza con `X` según meses de reporte. Si reporte >24, 24 X; cero conserva `PYMTS_HIST`; uno antepone X; el resto completa 24 posiciones.
9. **MOP:** caracteres `0` ⇒ 0; `M`, `-`, vacío, `D`, `X`, `U` ⇒ faltante; otros se castean numéricamente. `N_ATR=1` solo cuando MOP >1.
10. **Ventanas MOP:** máximos a 3/6/9/12/18 y atrasos a 3/6/18. Si faltan ventanas largas y existe la de 3, se propagan valores según el SAS.

## Agregación final confirmada en `04`

1. `CALCULA_VARS_TOTAL` agrupa todos los créditos por `ID_REF,ID_SEQ`; calcula máximos/medias MOP, NOATR, aperturas, cuentas de largo plazo, saldos y ratios.
2. Los `CASE ... ELSE 0` hacen que una población existente sin cuentas elegibles produzca suma cero. Los `MAX`/`MEAN` ignoran faltantes.
3. `CALCULA_VARS_SEGMENT` repite agregados con `WHERE OTORGANTE IN (...)` para BNX, BCO y FINAN. Si no existe el segmento no genera fila; el merge posterior deja sus variables faltantes.
4. `PCT_TOTSDO_VEN_A=SUM(SALDO_VEN abierto)/SUM(SALDO_TOTAL abierto)`. Los tres ratios revolventes usan `SUM(SALDO_TOTAL)/SUM(INIT_BAL)` en la población correspondiente.
5. Todos los ratios se truncan a cuatro decimales. Según `respuestas.txt`, denominador cero/faltante termina imputado como `-99999`.
6. El merge por `ID_REF,ID_SEQ` conserva de la pivote `LLAVE_SISTEMA`, `NUM_SOLICITUD`, `ID_REF` e `ID_SEQ`, y agrega las cuatro tablas de variables. Después ordena por `NUM_SOLICITUD`.

**Discrepancia de fuente:** el texto de `respuestas.txt` escribe `SUM(saldo_total)/SUM(CR_LIM)`, pero las expresiones visibles de `04_dnb_vars.sas` usan `INIT_BAL` en los tres ratios. Python sigue el SAS y deja constancia aquí; debe confirmarse al validar con producción.

## Catálogo de variables finales confirmadas

Los sufijos `_a`, `_t` y `_c` significan abiertas, todas y cerradas; `BNX`, `BCO`, `FINAN` filtran otorgante; revolvente/simple usan las listas anteriores.

| Variable | Interpretación implementada |
|---|---|
| `pct_totsdo_ven_a` | saldo vencido abierto / saldo total abierto |
| `sdo_revol_bmx_a` | suma saldo total, revolvente BNX abierto |
| `meanmaxmop9m_t` | media `MAXMOP9M`, todas |
| `cuentas_lp_c` | conteo largo plazo cerradas |
| `sdo_amort_bmx_a` | suma saldo total, simple BNX abierto |
| `meanmaxmop6m_t` | media `MAXMOP6M`, todas |
| `meanmaxmop3m_a` / `_t` | media `MAXMOP3M`, abiertas / todas |
| `tctasabiertasu18m` | suma indicador apertura 18 meses |
| `pct_util_rev_a` | saldo revolvente abierto / `INIT_BAL` revolvente abierto |
| `maxmaxmop9m_bco` | máximo `MAXMOP9M`, BCO |
| `pct_util_rev_bco_a` | ratio anterior restringido a BCO |
| `meanmaxmop12m_t` | media `MAXMOP12M`, todas |
| `maxmaxmop12m_bco` | máximo `MAXMOP12M`, BCO |
| `init_bal_revol_finan_a` | suma `INIT_BAL`, revolvente FINAN abierto |
| `meanmaxmop9m_a` | media `MAXMOP9M`, abiertas |
| `tctasabiertasu12m` | suma indicador apertura 12 meses |
| `maxnoatr6m_a` | máximo `NOATR6M`, abiertas |
| `maxmaxmop6m_bco` | máximo `MAXMOP6M`, BCO |
| `cuentas_lp_t` | conteo largo plazo, todas |
| `maxmesesapert_bco` | máximo `MESES_APERT`, BCO |
| `maxmesesapertura` | máximo `MESES_APERT`, todas |
| `sdo_ven_a` | suma saldo vencido abierto |
| `init_bal_bmx_a` | suma `INIT_BAL`, BNX abierto |
| `sdo_total_bmx_a` | suma saldo total, BNX abierto |
| `pct_util_rev_finan_a` | ratio revolvente abierto restringido a FINAN |

## Sugerencias para API

- Validar con SAS el denominador `INIT_BAL` frente a la mención `CR_LIM` de `respuestas.txt`; no usar `AMT_MAX_CR` de TL como sustituto.
- Mantener ratios de sumas, truncamiento a cuatro decimales e imputación `-99999`; no sustituirlos por medias de ratios ni redondeo.
- Consultar una sola vez el último reporte DnB de la solicitud; no reciclar historiales de consultas.
- Evitar convertir categorías no reconocidas a BNX/BCO por defecto.
- Comparar insumos, `IBC_CR_PREP` y las 26 salidas contra un caso de oro por `ID_REF,ID_SEQ`.
- `PROC SQL` de `VALID_FOLIOS` termina con `RUN` en vez de `QUIT`; revisar el archivo original antes de automatizarlo.
