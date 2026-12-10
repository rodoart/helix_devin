# Contrato para API y riesgos de equivalencia

## Contrato mínimo de entrada

- `id_ref`: cadena; ejemplo `202112317990049362`. Sus primeros ocho caracteres representan la fecha de invocación (`yyyyMMdd`). No usar IEEE-754 de 64 bits: enteros de esta longitud pueden perder precisión en JavaScript y otros clientes.
- `id_seq`: entero o cadena sin transformación; ejemplo `73763953`. En PFAEs, `id_seq_hist` de la pivote corresponde a `id_seq` del buró.
- `rows`: lista de créditos de una sola solicitud. No mezclar solicitudes en una llamada.
- `rows_2`: tabla opcional de tipos de cambio con `fecha`, `tipo_usd`, `tipo_udi`.
- `rows_3`: consultas IQ, solo necesarias para tres variables PFAEs; incluye `dt_rqst_bur`, `mis_date` y `typ_con` sin prefiltrar.

Conviene separar el contrato externo estable de los nombres heredados de SAS. Una capa de adaptación debe validar campos obligatorios, tipos, fechas, duplicados y moneda antes de invocar estas funciones.

## Semántica que debe conservarse

1. **Faltantes.** En este código `math.nan` representa el `.` de SAS. Los agregadores `SUM`, `MEAN` y `MAX` ignoran faltantes; `SUM` sin valores válidos queda faltante. No sustituir indiscriminadamente por cero.
2. **NaN en transporte.** NaN e Infinity no son JSON estándar. Al publicar una API, convertir faltantes a `null` en el borde, sin cambiarlos antes de aplicar reglas que distinguen faltante de cero.
3. **Ratios especiales.** `SQLRatio` trunca hacia cero (`int`, no redondeo) después de multiplicar por 100 y divide entre 100. Sus códigos `-9999900`, `-9999901`, `-9999902`, `-9999910`, `-9999911`, `-9999920`, `-9999921` distinguen numerador/denominador faltante, cero o negativo. Deben llegar intactos al modelo.
4. **Efecto en otros agregados.** Un ratio especial puede participar en un `MEAN` o `MAX` posterior. Por eso aparecen umbrales negativos grandes en los JSON. Convertir los códigos a `null` o cero cambia la variable final.
5. **Apertura.** `ABIERTA=1` significa fecha de cancelación faltante, no necesariamente vigencia comercial a la fecha API. DnB usa `DT_CLO`; TL usa `DT_CANC`.
6. **Antigüedad.** DnB y accionistas usan `INTCK(...,'C')` para apertura; `MESES_REPORTE` no usa continuo. Las ventanas excluyen antigüedad cero y negativa: `0 < meses <= N`.
7. **Historial.** Se desplaza con `X` según el mes de reporte y se limita a 24 posiciones. Un `0` es pago al corriente; `1` no cuenta como atraso mayor a uno; `X`, `D`, `U`, vacío y otros códigos especificados son faltantes. DnB/PFAEs reconocen `-`; accionistas muestra `.`. No unificar sin validación.
8. **Divisores del historial.** Las medias DEL usan `SUM(valores no faltantes)/C`, donde `C` acumula valores estrictamente positivos hasta la ventana. No equivalen a la media SAS convencional. `C=0` produce faltante.
9. **Utilización.** `MAXLINEA=max(AMT_MAX_CR,AMT_CR_LMT)` y `MAXSDO=max(AMT_CURR_REMN,AMT_OUT_DT_REMN)`. Si línea <= 1 y saldo > 1, la línea se sustituye por saldo.
10. **MOP actual.** Accionistas elimina caracteres `U` y `R` antes de convertir a número. Definir validación para cadenas vacías o no numéricas.
11. **Ratios DnB.** Son ratios de sumas truncados a cuatro decimales. El denominador revolvente del SAS es `INIT_BAL`; denominador cero/faltante se imputa `-99999` según `respuestas.txt`. No confundir con los códigos `SQLRatio` de TL.
12. **Consultas IQ.** Los cortes 91/181 días solo tienen cota superior y filtran `TYP_CON=MI/UK`; la ventana 4–9 meses usa meses calendario y no filtra tipo. No deduplicar folios.

## Diferencias entre componentes que no deben unificarse

- PFAEs filtra `TYP in ('0','1')`; accionistas no tiene ese filtro.
- Ambos eliminan observaciones `AD`, `SC`, `FN`, `LS` y cancelaciones anteriores a apertura.
- Accionistas calcula ventanas de apertura 6/9/12 meses y más métricas MOP/DEL que PFAEs.
- Los sufijos DnB `_a`, `_t`, `_c` significan abiertas, total y cerradas; `04_dnb_vars.sas` confirma sus filtros y poblaciones.

## Moneda

SAS promedia diarios por mes y redondea a cinco decimales, une por `month(DT_RPT)` y convierte seis importes cuando `ID_CCY='US'` o `'UD'`. Un faltante en el tipo de cambio produce importe faltante y después cero en los cuatro campos usados por saldos. Para producción se recomienda **rechazar o alarmar** una tasa faltante en vez de ocultarla; si se cambia ese comportamiento, debe aprobarse como diferencia funcional.

La fecha relevante es el reporte del crédito, no la fecha de llamada. Para baja latencia, publicar una tabla mensual versionada e inmutable en memoria o caché; no consultar Banxico por cada solicitud.

## Joins, duplicados y atomicidad

- La pivote se deduplica por llave, pero la tabla de créditos puede devolver muchas filas por solicitud.
- Un join por mes de moneda mal granular duplica créditos y altera todas las sumas/medias.
- En PFAEs, la salida final vuelve a unirse por `ID_REF,ID_SEQ_HIST`; en accionistas, el merge inicial usa las mismas llaves y luego `LLAVE_SISTEMA` para etiquetas.
- Leer una instantánea consistente de todos los créditos. No combinar respuestas de distintas fechas de buró dentro de una solicitud.

## Riesgos online y recomendaciones

- **Latencia:** precargar catálogos y tipos de cambio; una llamada de buró por solicitud; preparar una vez y calcular todas las variables sobre memoria. Las funciones individuales son explicativas, no una arquitectura que deba repetir la preparación por variable.
- **Tiempo:** fijar `MIS_DATE`/fecha de corte en la solicitud y hacerla explícita en logs. No depender del reloj de cada worker.
- **Texto:** definir trim, mayúsculas y conservación de espacios internos. `BANCO` no equivale a cualquier otorgante que contenga banco; otros predicados sí usan `BANAMEX` por contenido.
- **Validación:** probar créditos vacíos, historial corto/largo, cancelación inválida, divisores cero, moneda desconocida, fechas imposibles y códigos especiales.
- **Pruebas de oro:** ejecutar SAS y el nuevo servicio sobre el mismo corte y comparar las 68 variables bit a bit o con tolerancia documentada. Los ejemplos sintéticos solo demuestran ejecución, no equivalencia.
- **Observabilidad:** registrar conteos de filas entrantes, excluidas, agrupadas, tasas faltantes y variables faltantes, sin exponer historiales o datos sensibles en logs.
- **Versionado:** fijar conjuntamente versión de reglas, catálogo de productos, tipos de cambio y artefacto entrenado.

## Bloqueos funcionales pendientes

1. Confirmar `pctctasven_u13_24m_t`, `pctctas_pctmop1_6m_1006m` y `meannoatr12m_t` de Accionistas.
2. Validar los SAS transcritos de imágenes contra los archivos originales y reconciliar las salidas DnB/IQ con casos de oro.
3. Resolver en validación la discrepancia documental `CR_LIM` (`respuestas.txt`) frente a `INIT_BAL` (`04_dnb_vars.sas`), y ubicar la etapa productiva que imputa `-99999`.
4. Las 14 variables Datapull TL tienen funciones explicativas en `api_reference/datapull_pfaes.py` y `api_reference/datapull_acc.py`, con entradas y baseline sintéticos. Falta validarlas contra salidas PySpark de oro. B2 está corregido en ambas fuentes y B1 en ACC; la revisión de la colecta completa dejó pendientes los nombres de importación y la carga de `parse_vars_types` descritos en `07_datapull_online.md`.
