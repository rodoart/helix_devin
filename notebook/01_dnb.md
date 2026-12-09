# DnB online

## Archivos revisados

- `datapull/sas_codes_text/dnb/variables_dnb_cr_online/01_parametros.sas`
- `02_folios_dnb.sas`
- `03_bureau_prep_dnd.sas` (el nombre `dnd` se conserva de la estructura entregada)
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
| Persistencia prevista | Tabla de variables | `CFCQ.VARS_DB_CR_KAIZEN_DEP`; comentada una copia a `RDM.VARS_DB_CR_KAIZEN` |

La extracción es inner join por `ID_REF,ID_SEQ`. El sort elimina llaves repetidas de la pivote, no créditos repetidos del buró. Un comentario histórico menciona 1,600,437 filas y 47 columnas, pero no es un contrato actual.

**Vacío de origen:** no se entregó el paso que convierte `IBC_CR_PREP` en las 26 variables finales ni tampoco una creación activa de `DATA_OUT`. Tampoco aparecen `INIT_BAL` ni `CR_LIM` en la preparación. Las funciones finales de `api_reference/dnb.py` son, por tanto, interpretaciones documentadas, no equivalencia certificada.

## Parámetros y configuración hardcodeada

- `LAMBDA=0.05`, declarado pero no utilizado en el SAS DnB entregado.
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

## Catálogo de variables finales (todas con fórmula pendiente de confirmar)

Interpretación usada en Python: `_a` = abiertas, `_t` = todas, `_c` = cerradas; `BNX`, `BCO`, `FINAN` filtran otorgante; revolvente/simple usan las listas anteriores.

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
| `pct_util_rev_a` | saldo revolvente abierto / `CR_LIM` revolvente abierto |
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

- Solicitar el SQL faltante antes de congelar el contrato.
- Confirmar nombres/origen de saldo inicial y línea; evitar usar `AMT_MAX_CR` de TL como sustituto implícito.
- Resolver si ratios DnB usan promedio de ratios por crédito o ratio de sumas; Python implementa ratio de sumas.
- Evitar convertir categorías no reconocidas a BNX/BCO por defecto.
- `PROC SQL` de `VALID_FOLIOS` termina con `RUN` en vez de `QUIT`; revisar el archivo original antes de automatizarlo.
