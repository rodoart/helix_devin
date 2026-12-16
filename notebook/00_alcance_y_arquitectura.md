# Alcance y mapa de los modelos online

## Objetivo

Este directorio documenta la transformación de insumos a variables del ensemble Helix para sus tres componentes **online**. No incluye Débito ni Crédito batch, artefactos del modelo, pesos del ensemble ni cálculo del score. Los archivos SAS y Python/PySpark proceden de transcripciones visuales y deben contrastarse con sus fuentes antes de usarse en producción.

## Cobertura

`model_var_reference` contiene 82 variables online. La documentación cubre las **68 marcadas como SAS** y las **14 marcadas como Datapull**:

| Componente | Variables SAS | Con regla final entregada | Fórmula SAS ausente/inferida | Datapull documentadas |
|---|---:|---:|---:|---:|
| DnB | 26 | 26 | 0 | 0 |
| PFAEs | 16 | 13 TL + 3 IQ | 0 | 10 |
| Accionistas | 26 | 23 TL | 3 TL | 4 |
| **Total** | **68** | **65 finales** | **3 finales** | **14** |

Las tres funciones SAS inferidas de Accionistas están identificadas con `SUPUESTO` en su docstring. `api_reference` contiene 68 funciones explicativas SAS y 14 funciones Datapull TL, identificadas en módulos `datapull_*` y documentadas en `07_datapull_online.md`. La transcripción y las salidas sintéticas todavía deben validarse contra los archivos originales y resultados productivos.

## Documentos

- `01_dnb.md`: extracción, preparación y catálogo de las 26 variables DnB.
- `02_pfaes.md`: PFAEs, moneda, créditos TL, variables finales y consultas IQ.
- `03_accionistas.md`: accionistas, preparación ampliada y variables finales.
- `04_contrato_api_y_riesgos.md`: recomendaciones para una implementación online.
- `05_datos_y_ejecucion.md`: CSV sintéticos, ejecución, pruebas y estructura del código Python.
- `06_faltantes_pfae_dnb.md`: resolución de las dudas DnB/PFAEs y validaciones todavía necesarias.
- `07_datapull_online.md`: 14 variables Datapull, pipelines Python/PySpark, entradas/salidas y riesgos online.

## Código de referencia

`api_reference` usa únicamente la biblioteca estándar de Python:

- `common.py`: casteo, texto, fechas SAS/ISO, meses, historial, estadísticas y ratios.
- `tl_common.py`: preparación común de TransUnion + Círculo de Crédito (TL).
- `dnb.py`: 26 funciones DnB.
- `pfae.py`: 13 funciones TL y 3 funciones IQ.
- `accionistas.py`: 26 funciones SAS de accionistas.
- `datapull_tl_common.py`: preparación y UDF explicativas compartidas de Datapull TL.
- `datapull_pfaes.py`: 10 funciones Datapull TL de PFAEs.
- `datapull_acc.py`: 4 funciones Datapull TL de Accionistas.
- `accionistas_participacion.py`: normaliza `app_id`/`id_seq` y consolida las features Accionistas por `id_ref` después de calcularlas por `id_ref,id_seq`.
- `simulate_inputs.py`: genera los siete CSV sintéticos (cinco SAS y dos Datapull).
- `run_examples.py`: ejecuta las 82 variables SAS y Datapull TL sobre los ejemplos.
- `test_examples.py`: prueba las salidas esperadas de los cinco CSV SAS y las reglas comunes.
- `test_datapull_inputs.py`: valida los dos CSV Datapull y su cobertura documental.
- `test_datapull_examples.py`: ejecuta las 14 funciones Datapull TL y contrasta su baseline.
- `test_accionistas_participacion.py`: valida identificadores y ponderación posterior por participación.

El patrón es siempre una lista de diccionarios perteneciente a una solicitud. Los registros TL se agrupan conceptualmente por `ID_REF, ID_SEQ`; PFAEs conserva `ID_SEQ_HIST` en la pivote y lo enlaza con `ID_SEQ` del buró. Las llaves no se convierten a `float`.

## Flujo lógico

1. Seleccionar la solicitud y deduplicar la pivote cuando así lo hace SAS.
2. Extraer todos los créditos asociados; no deduplicar créditos salvo que la fuente lo establezca.
3. Normalizar fechas, saldos, moneda e historial por crédito.
4. Clasificar producto, otorgante, apertura y mora.
5. Agregar todas las filas de la solicitud para obtener una fila de variables.
6. Entregar las variables al artefacto ya entrenado, fuera del alcance actual.

Los JSON `quant_split*` son referencias de discretización del entrenamiento. Contienen `Infinity` y `-Infinity`, extensiones aceptadas por Python pero no por JSON estricto; no se utilizan en las funciones actuales.
