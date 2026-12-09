# Faltantes específicos de DnB y PFAEs

## Propósito y alcance

Este documento separa lo que sí puede rastrearse en el SAS entregado de lo que todavía debe proporcionar o confirmar el equipo dueño del modelo. Las funciones de `api_reference/` sirven como pseudocódigo ejecutable para el equipo de API; **no certifican equivalencia con el modelo productivo** cuando una regla está marcada como supuesto.

Quedan fuera de este documento las variables cuyo proceso es `Datapull` en `model_var_reference/`: se tratarán posteriormente con PySpark. Tampoco se incluyen Débito/Crédito batch, los artefactos entrenados ni el ensamble final.

## DnB

### Material disponible

- Extracción de créditos y preparación por crédito hasta `WORK.IBC_CR_PREP`.
- Reglas de fechas, apertura, antigüedad, saldos, plazo, otorgante, tipo de crédito e historial MOP.
- Nombres de las 26 variables SAS en `model_var_reference/dnb_componente.csv`.

### Faltantes que bloquean una equivalencia completa

1. **SQL o DATA STEP de las 26 agregaciones finales.** No se compartió el paso que transforma `IBC_CR_PREP` en las variables de salida. En consecuencia, las 26 funciones de `api_reference/dnb.py` son interpretaciones.
2. **Creación activa de `DATA_OUT`.** Existe la asignación del nombre de salida, pero no una etapa activa que construya esa tabla con las variables finales.
3. **Origen y nombre productivo de `INIT_BAL` y `CR_LIM`.** No aparecen en la preparación entregada. El código Python los recibe como columnas de entrada para poder ilustrar las fórmulas; no afirma que esos sean sus nombres reales.
4. **Semántica de sufijos y filtros.** Hay que confirmar `_a` = abiertas, `_t` = todas, `_c` = cerradas, y los filtros BNX/BCO/FINAN, revolvente y amortizable/simple.
5. **Definición de ratios y denominadores.** Python implementa `SUM(saldo_total) / SUM(CR_LIM)` y `SUM(saldo_ven) / SUM(saldo_total)`. Debe confirmarse que no sean medias de ratios por crédito, promedios ponderados con otra población, ni ratios con códigos especiales. También deben definirse los casos de denominador cero o faltante.
6. **Población de cada agregado.** Confirmar tratamiento de créditos sin categoría, faltantes, duplicados y registros sin historial, además de los límites exactos de las ventanas temporales.

### Qué se necesita para cerrar el pendiente

El código fuente que produce `DATA_OUT`, el esquema real de la tabla de entrada a esa etapa y un caso de reconciliación por `ID_REF,ID_SEQ`: insumos, `IBC_CR_PREP` y las 26 salidas calculadas por SAS. Hasta contar con ello, el fixture de pruebas solo protege la implementación Python de los supuestos actuales.

## PFAEs

### Material disponible

Las **13 variables TL sí tienen regla final** en `datapull/sas_codes_text/pfaes/variables_tl_pfaes_online/05_fix_tl_resp_tl_macro_features.sas`. También se dispone de la extracción, conversión de moneda, clasificación y preparación de historial. No faltan reglas finales para esas 13 variables.

### Faltantes: únicamente las tres variables IQ

| Variable | Supuesto temporal usado en Python | Información que falta |
|---|---|---|
| `No_Consult91d_CONMIUK` | Conteo de 0 a 91 días naturales, inclusive | Fuente, fecha de corte, filtro CONMIUK, extremos y deduplicación |
| `No_ConsDe4a9m` | Conteo con antigüedad mensual de 4 a 9, inclusive | Definición exacta de meses, población, extremos y deduplicación |
| `No_Consult181d_CONMIUK` | Conteo de 0 a 181 días naturales, inclusive | Fuente, fecha de corte, filtro CONMIUK, extremos y deduplicación |

En concreto, se debe proporcionar o confirmar:

- **Tabla y columnas fuente:** nombre productivo, columna de fecha de consulta y campo que identifica CONMIUK.
- **Llave y grano:** relación con `ID_REF,ID_SEQ` y definición de qué constituye una consulta.
- **Fecha de corte:** confirmar que sea `MIS_DATE`/`IQ_DATE` o la fecha YYYYMMDD contenida en `ID_REF`, y cómo tratar diferencias entre ellas.
- **Ventanas:** confirmar días naturales frente a `INTCK`, inclusión de los días/meses extremos y tratamiento de fechas futuras o faltantes.
- **Filtro CONMIUK:** valores admitidos y si debe aplicarse también a `No_ConsDe4a9m`.
- **Deduplicación:** conteo de eventos o de `FOLIO_CONSULTA` distintos, y reglas para folios repetidos.

El código actual presupone que `rows_3` ya contiene únicamente consultas CONMIUK de la solicitud. Cuenta filas, no folios distintos, y no filtra por la columna `FUENTE`. Estas decisiones son deliberadamente visibles en los docstrings para que no se trasladen a producción como hechos confirmados.

### Qué se necesita para cerrar el pendiente

El SQL/SAS de las tres variables IQ y un ejemplo fechado que cubra los límites 0/91/181 días y 4/9 meses, consultas repetidas, otra fuente distinta de CONMIUK y fechas faltantes. La salida esperada de los CSV sintéticos no sustituye esa validación.
