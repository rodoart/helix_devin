# Alcance y mapa de los modelos online

## Objetivo

Este directorio documenta la transformación de insumos a variables del ensemble Helix para sus tres componentes **online**. No incluye Débito ni Crédito batch, artefactos del modelo, pesos del ensemble ni cálculo del score. Los archivos SAS proceden de una transcripción visual y deben contrastarse con sus fuentes antes de usarse en producción.

## Cobertura

`model_var_reference` contiene 82 variables online. Este trabajo cubre las **68 marcadas como SAS**:

| Componente | Variables SAS | Con SQL final entregado | Fórmula ausente/inferida | Datapull pendientes |
|---|---:|---:|---:|---:|
| DnB | 26 | 0 agregaciones; sí preparación | 26 agregaciones | 0 |
| PFAEs | 16 | 13 TL | 3 consultas IQ | 10 |
| Accionistas | 26 | 23 TL | 3 TL | 4 |
| **Total** | **68** | **36 finales + preparación** | **32 finales** | **14** |

Las funciones inferidas están identificadas con `SUPUESTO` en su docstring. No son una afirmación de equivalencia con el modelo productivo.

## Documentos

- `01_dnb.md`: extracción, preparación y catálogo de las 26 variables DnB.
- `02_pfaes.md`: PFAEs, moneda, créditos TL, variables finales y consultas IQ.
- `03_accionistas.md`: accionistas, preparación ampliada y variables finales.
- `04_contrato_api_y_riesgos.md`: recomendaciones para una implementación online.
- `05_datos_y_ejecucion.md`: CSV sintéticos, ejecución, pruebas y estructura del código Python.
- `06_faltantes_pfae_dnb.md`: artefactos y reglas aún necesarios para validar DnB y PFAEs.

## Código de referencia

`api_reference` usa únicamente la biblioteca estándar de Python:

- `common.py`: casteo, texto, fechas SAS/ISO, meses, historial, estadísticas y ratios.
- `tl_common.py`: preparación común de TransUnion + Círculo de Crédito (TL).
- `dnb.py`: 26 funciones DnB.
- `pfae.py`: 13 funciones TL y 3 funciones IQ.
- `accionistas.py`: 26 funciones de accionistas.
- `simulate_inputs.py`: genera los cinco CSV sintéticos.
- `run_examples.py`: ejecuta las cadenas completas sobre una solicitud.
- `test_examples.py`: prueba las salidas esperadas de los CSV y las reglas comunes.

El patrón es siempre una lista de diccionarios perteneciente a una solicitud. Los registros TL se agrupan conceptualmente por `ID_REF, ID_SEQ`; PFAEs conserva `ID_SEQ_HIST` en la pivote y lo enlaza con `ID_SEQ` del buró. Las llaves no se convierten a `float`.

## Flujo lógico

1. Seleccionar la solicitud y deduplicar la pivote cuando así lo hace SAS.
2. Extraer todos los créditos asociados; no deduplicar créditos salvo que la fuente lo establezca.
3. Normalizar fechas, saldos, moneda e historial por crédito.
4. Clasificar producto, otorgante, apertura y mora.
5. Agregar todas las filas de la solicitud para obtener una fila de variables.
6. Entregar las variables al artefacto ya entrenado, fuera del alcance actual.

Los JSON `quant_split*` son referencias de discretización del entrenamiento. Contienen `Infinity` y `-Infinity`, extensiones aceptadas por Python pero no por JSON estricto; no se utilizan en las funciones actuales.
