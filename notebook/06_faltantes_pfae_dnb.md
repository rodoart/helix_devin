# Resolución de dudas de DnB y PFAEs

## Propósito y alcance

Las fotos incorporadas posteriormente añadieron `04_dnb_vars.sas`, `iq_pfaes.sas` y `respuestas.txt`. Con ese material ya no faltan las agregaciones finales de las 26 variables DnB ni las tres reglas IQ de PFAEs. Las funciones de `api_reference/` se actualizaron para seguir esas fuentes.

Esto no certifica equivalencia productiva: los SAS proceden de transcripción visual y los CSV son sintéticos. Se requiere comparar entradas y salidas con una ejecución real de SAS. Las variables Datapull se documentan aparte en `07_datapull_online.md`; Débito/Crédito batch, artefactos entrenados y ensamble quedan fuera de alcance.

## DnB: dudas resueltas

| Duda anterior | Resolución |
|---|---|
| Agregaciones desde `IBC_CR_PREP` | `04_dnb_vars.sas` contiene `CALCULA_VARS_TOTAL` y `CALCULA_VARS_SEGMENT` |
| Creación de `DATA_OUT` | El archivo termina con merge de pivote, total, BNX, BCO y FINAN por `ID_REF,ID_SEQ` |
| Origen de `INIT_BAL` y `CR_LIM` | `respuestas.txt` confirma que vienen directamente en `INT_IBC_CR_PYME_TXN_D` |
| Sufijos y filtros | `_a` abiertas, `_t` todas, `_c` cerradas; BNX/BCO/FINAN y flags del prep confirmados |
| Fórmula de ratios | Ratios de sumas, truncados a cuatro decimales; vencido usa saldo vencido/saldo total |
| Población | GROUP BY por solicitud y `WHERE OTORGANTE` para segmentos; CASE/WHERE definen los subconjuntos |
| Historial consultado | Se usa el último reporte consultado a DnB, no un historial reciclado |

`respuestas.txt` también indica que denominador cero o faltante produce missing que después se imputa `-99999`. Las funciones DnB aplican esa regla a los ratios. La imputación física no aparece en las 116 líneas transcritas de `04_dnb_vars.sas`, por lo que todavía debe ubicarse en el flujo productivo.

### Discrepancia que debe validarse

El texto de `respuestas.txt` menciona `SUM(saldo_total)/SUM(CR_LIM)`, pero las tres expresiones revolventes visibles en `04_dnb_vars.sas` dividen entre `SUM(INIT_BAL)`. La implementación Python sigue el **código SAS**, no esa frase aislada. Esta diferencia debe resolverse con el archivo original y un caso de oro antes de congelar producción.

## PFAEs: dudas IQ resueltas

La fuente es `CI_S.INT_IBC_IQ_PYME`, enlazada a una pivote `IQ=1` deduplicada por `ID_REF,ID_SEQ_HIST`. La fecha de consulta es `DT_RQST_BUR` y el corte `MIS_DATE`.

- `No_Consult91d_CONMIUK`: cuenta filas con antigüedad `<=91` días y `TYP_CON IN ('MI','UK')`.
- `No_Consult181d_CONMIUK`: misma regla con `<=181` días.
- `No_ConsDe4a9m`: cuenta `INTCK MONTH >3 AND <=9`, sin filtro `TYP_CON`.
- Los meses son cambios de mes calendario, independientemente del día.
- No existe cota inferior de días: antigüedades negativas cuentan en 91/181.
- No se deduplican folios de consulta; únicamente se deduplica la pivote antes del join.

Por tanto, `rows_3` ya no se presupone filtrado a CONMIUK: las funciones de 91/181 aplican `typ_con` internamente y la de 4–9 meses deliberadamente no lo aplica.

## Validaciones todavía necesarias

1. Contrastar las transcripciones `04_dnb_vars.sas` e `iq_pfaes.sas` con los archivos originales.
2. Ejecutar un caso de oro por `ID_REF,ID_SEQ`: insumos, `IBC_CR_PREP` y 26 salidas DnB; insumos IQ y tres conteos PFAEs.
3. Confirmar la discrepancia `INIT_BAL`/`CR_LIM` y la etapa de imputación `-99999`.
4. Probar en SAS los límites 91/181 días, meses 4/9, fechas futuras/faltantes, duplicados y valores `TYP_CON` distintos de MI/UK.
5. Mantener `MIS_DATE` y la instantánea de buró consistentes en una llamada online.

## Pendiente fuera de estas respuestas

Estas fotos no aportan las agregaciones de tres variables SAS de **Accionistas**: `pctctasven_u13_24m_t`, `pctctas_pctmop1_6m_1006m` y `meannoatr12m_t`. Sus funciones siguen marcadas como `SUPUESTO` y no deben promoverse a producción sin su SQL o resultados de reconciliación. El detalle está en `03_accionistas.md`.
