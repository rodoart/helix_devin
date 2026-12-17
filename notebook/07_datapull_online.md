# Variables Datapull online (Python/PySpark)

## Alcance y advertencias

Este documento cubre las **14 variables marcadas como `Datapull`** en `model_var_reference`: 10 de PFAEs y 4 de Accionistas. La fuente es Python/PySpark, no SAS; por tanto, las etapas descritas aquí son las del datapull online. Las variables SAS de los mismos componentes permanecen documentadas por separado en `02_pfaes.md` y `03_accionistas.md`.

Se revisaron las dos copias independientes:

- `datapull/online/pfaes_tl/`, con tabla `gcdismsg_staging.helix_pyme_pfaes_tl` y rutas `dp_tl` / `pfaes_tl_mrp`.
- `datapull/online/acc_tl/`, con tabla `gcdismsg_staging.helix_pyme_acc_tl` y rutas `dp_tl_acc` / `acc_tl_mrp`.

La lógica funcional compartida es la misma. ACC cambia la tabla, las rutas y la construcción visible de identificadores. Ambas copias proceden inicialmente de transcripciones de imágenes y **no se han ejecutado contra Hive**. Las dos colectas ya incluyen lectura de tabla, vista temporal, identificadores, vintage, selección, parseo y escritura; la revisión estática detectó pendientes de importación detallados abajo. Compilar sintácticamente no demuestra equivalencia con el modelo productivo.

Esta entrega documenta las reglas, aporta entradas sintéticas y contiene 14 funciones Python explicativas en `api_reference/datapull_pfaes.py` y `api_reference/datapull_acc.py`. Su baseline procede del código de referencia, no de PySpark, y no sustituye pruebas de oro.

## Archivos revisados y responsabilidad

| Archivo, dentro de cada fuente | Responsabilidad |
|---|---|
| `config.py` | Tabla Hive, rutas HDFS/locales y ubicación de módulos |
| `make_file.mk` | Orquestación `spark2-submit`, periodo y cola |
| `data_pull/0_intl_collect.py` | Lectura Hive, identificadores, normalización de vintage, selección, parseo y escritura colectada |
| `data_pull/parse_vars.py` | Minúsculas, casteos, renombres, `mis_date` y tabla pivote |
| `data_pull/1_intl_main_script_appLevel.py` | Pipelines total/producto y agregaciones de créditos |
| `data_pull/payments_h.py` | Alineación, relleno, categorías, rachas, MOP, agregación y pivote |
| `data_pull/intl_pull_appLevel.py` | Agregados de saldos, mora, pagos y demás variables por solicitud |
| `data_pull/2_intl_aggregate_appLevel.py` | Unión de las tres ramas, minúsculas, faltantes y truncamiento |
| `pivots/segmentacion.py` | Bandera de elegibilidad `hitIntl` |
| `arch_data/main_script_appid_arch.py` | Filtro elegible, casteos, faltantes y vector final |

## Insumos y contrato de datos

### Entrada original

La entrada visible es una tabla Hive con múltiples créditos por solicitud. `0_intl_collect.py` ya lee `NAME_TABLE`, crea `dfTemporalINTL` y selecciona llaves, contrato, otorgante, fechas, importes, contadores y `pymts_hist`. No se ha confirmado mediante ejecución el esquema físico, las particiones ni la existencia de todas las columnas seleccionadas.

La llave lógica para los ejemplos es:

- `id_ref`: texto, por ejemplo `202112317990049362`; sus primeros ocho caracteres son la fecha de llamada `yyyyMMdd`. No transportarlo como `float` ni como número en clientes que pierdan precisión.
- `id_seq`: texto o entero sin pérdida, por ejemplo `73763953`.
- `vintage`: fecha de corte. En los CSV canónicos se usa `2021-12-01`; el proceso convierte el vintage `yyyyMM` al primer día del mes.
- Una llamada debe contener una sola combinación `id_ref,id_seq,vintage` y todos sus créditos, no una mezcla de solicitudes.

En PFAEs, `0_intl_collect.py:63-66` asigna directamente `id_ref` a `datos_Demograficos`, `ref_oper`, `v_application_id` y `numcliente`. En ACC, `0_intl_collect.py:63-66` construye esos identificadores concatenando `id_ref + "_" + id_seq`. Ambos toman `vintage` de los primeros seis caracteres de `id_ref`; después, `parse_vars_types` renombra `datos_Demograficos` a `id_ref`. Las funciones `api_reference/datapull_*` reciben el `id_ref` externo original y `id_seq` por separado: no necesitan reproducir el identificador concatenado interno de ACC.

### Campos necesarios para las 14 variables

Los CSV usan nombres **posteriores** a la normalización: minúsculas y `amt_cr_lmt` en lugar de `val_cr_lmt`. Son un contrato canónico explicativo, no una reproducción del esquema Hive crudo.

| Grupo | Campos | Uso |
|---|---|---|
| Identificación y corte | `id_ref`, `id_seq`, `vintage`, `mis_date`, `dt_rcnt_pymt_hist` | Agrupación, deduplicación, alineación y antigüedad |
| Clasificación | `id_con`, `typ_cr`, `nm_grntor` | Categoría de producto y predicados Banamex/no Banamex |
| Historial | `pymts_hist` | Rachas, MOP máximo, posiciones y longitud de vista |
| Saldos y mora | `amt_out_dt_remn`, `amt_morosity` | Saldo vencido total y saldo moroso total/Banamex |
| Pagos | `no_out_dt_pymts`, `no_pymts` | Numerador y denominador de pagos vencidos no Banamex |
| Atributos conservados del `select` | `dt_open`, `dt_canc`, `no_pymt_freq`, `amt_curr_remn`, `amt_cr_lmt`, `amt_max_cr`, `amt_pymt`, `no_mth_lst_pymt`, `no_lates_6_mth`, `no_lates_12_mth`, `no_lates_24_mth`, `ind_curr_mop`, `ind_wrst_mop_24_mth`, `ind_calification`, `dt_morosity`, `dt_lst_pymt`, `dt_lst_buy`, `dt_oldest_pymt_hist` | Campos usados por las agregaciones completas o por la preparación compartida; no todos intervienen en las 14 seleccionadas |

El `select` visible exige además muchas columnas de cuenta, moneda, saldos por bucket y banderas (`id_acct`, `id_bsunit`, `id_bur`, `typ`, `id_obsvn`, `id_ccy`, `amt_remn_*`, `rate_exch`, entre otras). Deben obtenerse del esquema real para ejecutar el pipeline completo; no son necesarias para explicar las 14 fórmulas y no se inventan en los CSV canónicos.

### Casteos visibles

`parse_vars.py` convierte a texto `datos_Demograficos`, `id_con`, `typ_cr`, `nm_grntor`, `no_pymt_freq` y `pymts_hist`; a `double`, `val_cr_lmt`, `amt_curr_remn`, `amt_max_cr`, `amt_pymt` y `amt_out_dt_remn`; y a fecha ISO `dt_canc`, `dt_open`, `dt_lst_buy` y `dt_rcnt_pymt_hist`. `mis_date` se sustituye por el primer día de `--year`. Las agregaciones también consumen importes y contadores que no aparecen en ese diccionario de casteo: su esquema debe validarse explícitamente en la API.

## Parámetros hardcodeados

| Parámetro/configuración | Valor y alcance |
|---|---|
| Diccionario MOP | `X=0`, `0=0`, `D=0`, `U=-1`, `Y=0`, `R=0`; dígitos `0`–`9` se convierten a entero |
| `gap` | `0` en alineación total y por producto |
| Vista de alineación | `view=""` en `pipe_full.full_vector` y `pipe_product.align`: se conserva la longitud y el total toma el máximo observado; no es una ventana fija de 24 en esta llamada |
| MOP y búsqueda de rachas | `view=24`, `period=3`, `consecutive=3`; cortes de 3, 6, 9, 12, 15, 18, 21 y 24 |
| `max_mop` | `full=1`, por lo que crea `max_mop_full` además de máximos por periodo |
| MOPs de flags/rachas | `mops=""` equivale a `[1,2,3,4,5,6,7]`; otras funciones iteran `range(8)[1:]` |
| `rmax_streak` | Los pipelines pasan `include_num=1` para conservar `mx_streak_*`; ACC ya usa `!=1` al eliminar y PFAEs aún conserva la condición anterior |
| `flag_full` | `exclusions=0`: no elimina `Y`, `X`, `0`, `D` ni `U` antes de comparar |
| Faltantes | `-1` en varias agregaciones/ratios y `-3` en producto, total y arquitectura; no son intercambiables |
| Periodo de make | `--year 202609`, fijo en `make_file.mk`, no derivado de `id_ref` |
| Recursos Spark | Cola `root.cognitive` dentro de scripts; `make_file.mk` invoca `root.analyst2`. Executors, memoria, paralelismo y particiones están fijos |
| Truncamiento final | `df_truncate` trunca hacia cero una lista de 23 columnas a 3 decimales. La lista usa `total_rchp_{1,2,3,5}m`; de las 14 seleccionadas, sólo `total_rchp_2m` de Accionistas queda afectada |

`val_value` indexa directamente el diccionario para caracteres no numéricos. Un código desconocido puede lanzar `KeyError`, no convertirse automáticamente en faltante.

## Etapas, transformaciones y archivos de salida

Las rutas siguientes se expresan relativas a `WORKING_PATH`; `{year}` es el argumento entero `yyyyMM`. `PATH_PIVOT` tiene una raíz distinta. Casi cada auxiliar se sobrescribe en modo `overwrite`.

### 1. Colecta y normalización

1. Seleccionar las columnas visibles de `NAME_TABLE` y normalizar `vintage` a fecha.
2. Aplicar `parse_vars_types`: minúsculas, casteos, `val_cr_lmt -> amt_cr_lmt`, `datos_Demograficos -> id_ref` y `mis_date` desde `--year`.
3. Crear la pivote con `numcliente=monotonically_increasing_id`, `vintage` y `v_application_id`.

Salidas:

- `historic/intl/{year}/intl_collect` (la escritura visible usa `path_collect`).
- `PATH_PIVOT/{year}/pivot` según la configuración esperada por la orquestación.

`numcliente` generado así no es un identificador estable entre ejecuciones ni una llave distribuida determinista. No debe usarse como identificador externo de API.

### 2. Deduplicación por solicitud

`idref_unique` calcula ventanas por `id_ref,vintage`, obtiene mínimos de `mis_date` e `id_seq` y conserva filas que cumplen ambas igualdades. No es un `dropDuplicates` completo: pueden permanecer varios créditos. También puede eliminar todas las filas si el mínimo de fecha y el mínimo de secuencia ocurren en registros distintos. Este comportamiento debe probarse antes de sustituirlo por una deduplicación “más natural”.

Salidas auxiliares: `tools/idref_unique` bajo cada rama y `processed/intl/{year}/aggregate/intl_pull/tools/idref_unique`.

### 3. Rama total: `pipe_full`

1. **Alinear:** diferencia en meses entre `vintage` y `dt_rcnt_pymt_hist`; si es positiva antepone `Y`, si es negativa recorta el inicio. Elimina `-` y espacios.
2. **Rellenar:** sustituye cada `X` por el valor anterior conocido; los `X` iniciales toman el primer valor no `X` disponible. Un historial compuesto solo por `X` queda vacío y se excluye.
3. **Consolidar:** separa hasta `view` posiciones, aplica `dict_mp`, toma el máximo por posición entre todos los créditos de `id_ref,vintage`, reconvierte `-1` a `U` y concatena `full_vector`. Añade `Category="Total"` y `view=length(full_vector)`.
4. **Calcular:** rachas máximas y normalizadas, racha ponderada, MOP máximo total/por periodo, posición de MOP, inicio de rachas y flags de historial uniforme.
5. **Pivotear:** concatena `Category + "_" + variable`, castea valores a `double` y agrupa con `pivot(...).avg("value")`.

Salida principal: `processed/intl/{year}/aggregate/features_full/Payment_Hist`. Cada UDF y paso escribe además bajo `features_full/tools/`; el pivote usa `features_full/temp_pivot/`.

El máximo por posición no equivale a concatenar el crédito más moroso ni a un máximo escalar de toda la solicitud. Conserva la secuencia temporal y puede construir una combinación que no existía en ningún crédito individual.

### 4. Rama por producto: `pipe_product`

Alinea, rellena y calcula por cada crédito, sin consolidar un `full_vector`. `category_intl` clasifica con reglas ordenadas; por ejemplo:

- `CC/TE/SC` con `typ_cr=R` → `tdc_rev`; con `O` → `tdc_sinlim`; el resto → `tdc`.
- `PL` → `personal`.
- `AU/AL`, o ciertos `MI/LS/SE` con otorgante que contiene `AUTOMOTRIZ` → `automovil`.
- `CT/CS/HA/PA/PQ/RF/FI/RC/PR/DE/AG/RD/OA/RN/PG/CE` → `PFAE`.

Después `behavior` agrupa por `id_ref,vintage,Category`, cuenta otorgantes y calcula mínimo/máximo de cada variable no excluida. **`behavior` se ejecuta antes del pivote**: por eso el nombre final es, por ejemplo, `PFAE_min_rchp_1m` y finalmente `pfae_min_rchp_1m`. El pivote vuelve a aplicar `avg("value")`, normalmente sobre una única fila agregada por categoría.

Salida principal: `processed/intl/{year}/aggregate/features_product/Payment_Hist`, con auxiliares bajo `features_product/tools/` y `features_product/temp_pivot/`.

### 5. Agregaciones de saldos, mora y pagos

`agg_intl1` y `agg_intl2` agrupan por `id_ref,id_seq,vintage`. Antes imputan frecuencia nula: `M` para `typ_cr I/M` y `Z` para `O/R`. `agg_intl2` renombra temporalmente las llaves y ambas ramas se unen con left join por las tres llaves; se eliminan llaves duplicadas y `sdo_vig_cliente2`.

Salida: `processed/intl/{year}/aggregate/intl_pull/final_output`.

### 6. Unión de las ramas

1. Leer producto y total; renombrar `id_ref -> v_application_id`, `vintage -> vintage_date` y rellenar nulos con `-3`.
2. Leer agregados, armonizar llaves y hacer left join primero con producto y luego con total.
3. Convertir todos los nombres a minúsculas. Esto explica `PFAE_... -> pfae_...` y `Total_... -> total_...`.
4. Escribir la versión completa y generar `final_output_truncate`: para cada columna de `to_trunc`, multiplicar por 1000, convertir a `LongType` y dividir entre 1000. Esto trunca hacia cero a tres decimales; no redondea.

Salidas sucesivas:

- `processed/intl/{year}/auxiliar/product_full`
- `processed/intl/{year}/final_output_full`
- `processed/intl/{year}/final_output_full_all_var`
- `processed/intl/{year}/final_output_truncate`

**Bug del Datapull TL original — nulos posteriores al join.** El `fillna(-3)` de producto/total ocurre antes de los left joins. Si una solicitud no produjo ninguna fila en una de esas ramas, el join crea nulos después del relleno y `final_output_truncate` conserva esos nulos. Esto no depende de que exista un solo crédito: varios créditos sin historial producen el mismo caso. Si la fila agregada sí existe, pero una categoría, un vector o un denominador es faltante, el valor imputado sigue siendo `-3`.

`api_reference/datapull_acc.py` reproduce este bug por defecto mediante `preserve_original_null_join_bug=True`: devuelve `math.nan`, que la API debe serializar como `null`, únicamente cuando no existe la fila producto/total correspondiente. Con `preserve_original_null_join_bug=False` se desactiva la emulación y se recupera el comportamiento anterior de `-3`. La implementación se limita al caso validado de ACC; no cambia las salidas de PFAEs. La capa `accionistas_participacion.py` expone el mismo parámetro y propaga el faltante.

### 7. Segmentación y arquitectura

`clientesBanderas` calcula meses desde `dt_open` hasta vintage, deduplica por mínimo `id_seq` y define `hitIntl=1` únicamente cuando `maxmob==3`. La arquitectura une esa bandera, conserva solo `hitIntl==1`, castea columnas no string/double/date a `double`, rellena nulos con `-3` y aplica `VectorAssembler`.

Salidas:

- `PATH_PIVOT/{year}/arquitecturas` y `auxiliar/banderas/clientesHit`.
- `processed/intl/{year}/auxiliar/arq_hit`.
- `arch_data/sources/intl/{year}/arch_intl`, con llaves conservadas y `all_features_vector`.

## Las 14 variables finales

### PFAEs (10)

| Variable final | Cálculo y linaje |
|---|---|
| `sdo_venc_cliente` | `agg_intl1`: suma de `amt_out_dt_remn` sobre todos los créditos agrupados por `id_ref,id_seq,vintage`; sin filtro de producto u otorgante. |
| `sdo_moroso_cliente_banamex` | `agg_intl2`: suma de `amt_morosity` cuando `nm_grntor` contiene `BANAMEX` **o** `SOFOM`; el resto aporta cero. |
| `pct_outp_cliente_no_banamex` | `agg_intl2`: `out_pay_cliente_no_banamex / pay_cliente_no_banamex` si el denominador es mayor que cero; en otro caso `-1`. Los dos agregados suman respectivamente `no_out_dt_pymts` y `no_pymts` bajo el predicado literal `not contains(BANAMEX) OR not contains(SOFOM)`. |
| `total_max_mop_full` | Rama total: máximo de los valores MOP de `full_vector`, según `dict_mp`. Puede ser `-1` si solo hay valores mapeados a ese valor; historial nulo/vacío produce nulo antes del tratamiento posterior. |
| `total_rmx_streak_4m` | Rama total: máximo número de posiciones consecutivas con MOP 4 dividido entre `view` de `full_vector`. No es conteo total de cuatros. |
| `total_rmx_streak_7m` | Igual que la anterior para MOP 7. |
| `automovil_min_rchp_1m` | Por crédito, `streak_weight_search` para MOP 1; `behavior` toma el mínimo dentro de `Category=automovil`; el pivote genera `automovil_min_rchp_1m`. |
| `pfae_min_rchp_1m` | La misma racha ponderada de MOP 1, mínimo dentro de la categoría `PFAE`; el nombre se normaliza a minúsculas al unir. |
| `tdc_rev_max_rchp_2m` | Racha ponderada de MOP 2 por crédito; `behavior` toma el máximo dentro de `tdc_rev`. |
| `automovil_max_rch_1m_9c` | `streak_first_search`: posición inicial, indexada desde 1, de la primera racha de nueve MOP 1 consecutivos; `0` si no existe. `behavior` toma el máximo para `automovil`. |

Definición de `rchp_{m}m`: sea `w_i = longitud - i` para posición `i` iniciando en cero. El denominador es `sum(w_i * mop_i)` sobre todas las posiciones. Se localiza la primera racha de longitud máxima del MOP objetivo y el numerador suma los pesos `w_i` de esa racha. El resultado es numerador/denominador; si el denominador es cero devuelve nulo. Usa el carácter original para localizar la racha y el diccionario para ponderar.

### Accionistas (4)

| Variable final | Cálculo y linaje |
|---|---|
| `total_mx_streak_2m` | Definición de `rmax_streak`: máximo de MOP 2 consecutivos en `full_vector`, **sin dividir entre `view`**. ACC conserva el conteo con la corrección `include_num != 1`. |
| `sdo_moroso_cliente` | `agg_intl2`: suma total de `amt_morosity`, sin filtro de otorgante. |
| `personal_min_view` | `behavior`: mínimo de `view` dentro de `Category=personal`. `view` es la longitud de `align_payment` antes del relleno, no la longitud del vector total ni una constante 24. |
| `total_rchp_2m` | Rama total: racha ponderada de MOP 2 sobre `full_vector`, con la fórmula anterior; no pasa por `behavior`. La salida final se trunca hacia cero a tres decimales mediante `df_truncate`. Si existe la fila total, el faltante `-3` se conserva; si no existe, el bug del join deja nulo. |

## Código Python explicativo para el equipo de API

Las 14 funciones se mantienen separadas de las variables SAS y llevan el prefijo de componente en el nombre del módulo:

- `api_reference/datapull_tl_common.py`: deduplicación, alineación, relleno, vector total, categorías, UDF y agregación por producto.
- `api_reference/datapull_pfaes.py`: 10 funciones `calculate_<variable>` y `calculate_all` de **Datapull TL PFAEs**.
- `api_reference/datapull_acc.py`: 4 funciones `calculate_<variable>` y `calculate_all` de **Datapull TL Accionistas**.
- `api_reference/accionistas_participacion.py`: separa/normaliza el `app_id` combinado de ACC antes de llamar a las funciones por `id_ref,id_seq`; opcionalmente consolida las variables finales por `id_ref` con `provicional_participacion`. Es una capa posterior, no parte del datapull original.

Todas reciben `rows: List[Dict[str, Any]]`, correspondiente a una sola solicitud `id_ref,id_seq`, y devuelven `float`. No necesitan `rows_2` ni joins externos. `calculate_all` comparte la preparación entre variables; llamar a cada función individual repite la preparación deliberadamente para mantener ejemplos autocontenidos.

```python
from api_reference import datapull_acc, datapull_pfaes

pfae_vars = datapull_pfaes.calculate_all(datapull_pfae_rows)
acc_vars = datapull_acc.calculate_all(datapull_acc_rows)
# Desactiva la emulación del bug de nulos posterior al left join:
acc_vars_con_menos_3 = datapull_acc.calculate_all(
    datapull_acc_rows,
    preserve_original_null_join_bug=False,
)
rmx4 = datapull_pfaes.calculate_total_rmx_streak_4m(datapull_pfae_rows)
mx2 = datapull_acc.calculate_total_mx_streak_2m(datapull_acc_rows)
```

Los docstrings de módulo detallan campos comunes y cada función documenta entrada, salida y regla. Los comentarios identifican el equivalente de `behavior GROUP BY id_ref,vintage,Category`, la consolidación por posición y los códigos de faltante. Como adaptación defensiva, los textos se recortan/pasan a mayúsculas y un código MOP desconocido produce `ValueError`; esto último hace explícito el fallo que el diccionario original provocaría.

`api_reference/sample_data/datapull_expected_output.json` guarda el baseline de las 14 funciones. `api_reference/test_datapull_examples.py` ejecuta tanto `calculate_all` como cada función individual y añade casos unitarios de alineación, relleno, rachas y faltantes. Este baseline es de regresión del código explicativo, no una salida PySpark.

## Problemas y recomendaciones para una API online

### Revisión de correcciones y validación pendiente

1. **B1 confirmado, con una copia aún distinta.** La regla correcta es eliminar `mx_streak_*` solo cuando `include_num != 1`. ACC ya contiene `!=` en `payments_h.py:163`; PFAEs todavía conserva `==` en la misma línea. La variable final afectada pertenece a ACC y las funciones de referencia implementan la regla confirmada. Conviene alinear PFAEs para que ambos pipelines generen el mismo conjunto intermedio.
2. **B2 resuelto.** Ambos `2_intl_aggregate_appLevel.py:113` llaman ahora `pyh.df_truncate`, coincidiendo con la definición de `payments_h.py`.
3. **B3: colecta completa, pero con errores estáticos pendientes.** Los dos archivos ya leen la tabla y construyen identificadores/vintage antes del parseo. No obstante, en ambos `0_intl_collect.py`:
   - `Dataframe` debe revisarse frente a `DataFrame`; el import actual falla antes de ejecutar.
   - `regex_replace` debe revisarse frente a `regexp_replace`; el import actual falla y la función se usa al normalizar vintage.
   - Falta registrar/importar `parse_vars_types` (por ejemplo, cargar `PARSE_VARS_PATH` e importar la función), por lo que la llamada de la penúltima sección quedaría sin definir después de corregir los imports.
4. **B4: validación pendiente.** El baseline nuevo procede del Python explicativo, no de PySpark. No se ejecutó la colecta ni el pipeline completo contra Hive; los riesgos describen revisión estática y pruebas unitarias, no un diagnóstico productivo.

### Semántica que debe conservarse o decidirse explícitamente

- **Predicado no Banamex:** el código usa `~contains(BANAMEX) | ~contains(SOFOM)`, no `~(contains(BANAMEX) | contains(SOFOM))`. Un otorgante que contiene ambos textos queda fuera; uno con solo uno de ellos queda dentro. Con `nm_grntor` nulo, la condición no es verdadera y el `when(...).otherwise(0)` aporta cero. Conservar para equivalencia y revisar aparte si es la regla de negocio deseada.
- **`search_last_mop`:** usa `re.search(...).start()+1`, es decir, la primera coincidencia, aunque el nombre/comentario sugiere la última. No afecta directamente a las 14 seleccionadas, pero sí a otras columnas del mismo vector.
- **Orden temporal:** la posición 1 es el extremo inicial del historial alineado y la ponderación da mayor peso a posiciones tempranas. Confirmar con el proveedor qué extremo es el mes más reciente; no invertir el historial por conveniencia.
- **Faltantes diferenciados:** producto/total usan `-3` cuando la fila agregada existe; el bug del join puede dejar nulo cuando no existe. Varias agregaciones usan `-1` y `arch` vuelve a rellenar `-3`. No aplicar un único cero global. Distinguir ausencia de fila, ausencia de categoría, historial vacío, denominador cero y dato inválido.
- **Tipos UDF:** muchas UDF numéricas se registran como `StringType` y luego se multiplican por 1 o se castean a `double`. La API debe devolver números, pero cualquier cambio de tipos en PySpark requiere pruebas de equivalencia, especialmente para nulos y valores especiales.
- **Códigos MOP:** `U=-1`, mientras `X,D,Y,R` se vuelven cero tras sus respectivas preparaciones. Un código desconocido puede abortar el cálculo. Definir validación de entrada sin cambiar silenciosamente códigos aceptados.
- **Categorías:** las reglas tienen orden, contenido de texto sensible a mayúsculas y hasta una etiqueta `micofinanciera` distinta de `microfinanciera` en otra rama. No unificar nombres sin revisar el contrato del artefacto.
- **Elegibilidad:** `hitIntl==1` depende de `maxmob==3`. No descartar solicitudes online con esta regla sin confirmar que corresponde a inferencia y no solo a una muestra histórica.
- **Orden del vector:** `VectorAssembler` recibe el orden actual de `final.columns`, no una lista explícita de las variables del catálogo. El orden de lectura Parquet o añadir/quitar columnas puede cambiar la posición de las features. La API debe usar un esquema ordenado, explícito y versionado con el artefacto.

### Diseño recomendado

1. Leer una instantánea consistente de todos los créditos de una solicitud y calcular las tres ramas en memoria; no ejecutar Spark, Hive ni decenas de escrituras HDFS por llamada.
2. Separar funciones puras de preparación/agregación de la orquestación. Evitar vistas temporales y registros UDF con nombres globales (`data_temp`, `data_split`, etc.), que no aíslan solicitudes concurrentes.
3. No reproducir `monotonically_increasing_id` ni rutas temporales en el servicio. Mantener `id_ref,id_seq,vintage` como correlación y entregar una fila de variables con orden de esquema fijo.
4. Versionar juntos diccionario MOP, categorías, tratamiento de faltantes, lista ordenada de variables y artefacto entrenado.
5. Crear pruebas de oro con el PySpark original corregido/confirmado: historiales vacíos, solo `X`, `X` iniciales, caracteres desconocidos, fechas nulas, MOP 2/4/7, rachas de 9, ausencia de categorías, otorgantes nulos, Banamex/SOFOM y denominadores cero.
6. Registrar métricas no sensibles: número de créditos, filas eliminadas por deduplicación, longitudes de historial, categorías ausentes y variables nulas. No registrar historiales completos ni datos personales.

## Datos sintéticos y validación

Se generan dos entradas canónicas de 15 créditos cada una:

- `api_reference/sample_data/datapull_pfaes_input.csv`
- `api_reference/sample_data/datapull_acc_input.csv`

Comparten la llave `202112317990049362 / 73763953`, corte diciembre de 2021, historiales de 24 caracteres y productos suficientes para `tdc_rev`, `automovil`, `PFAE` y `personal`. Incluyen una racha de nueve unos, MOP 2/4/7, códigos especiales, saldos/mora/pagos no nulos y otorgantes Banamex/no Banamex. Son datos artificiales para recorrer reglas, no una distribución de clientes ni salidas esperadas del modelo.

`api_reference/test_datapull_inputs.py` valida estructura, llaves, campos, historiales y cobertura documental. `api_reference/test_datapull_examples.py` comprueba las 14 salidas contra `datapull_expected_output.json` y ejercita las funciones individuales. Ninguno ejecuta los pipelines PySpark ni certifica equivalencia productiva.

## Reconciliación de tres casos PFAEs con desfase de corte

Se transcribieron tres insumos y sus salidas calculadas/esperadas bajo `data/api_reference/2026-09/all_id_refs/`; esa carpeta contiene datos sensibles y está excluida de Git. En los tres casos, las funciones de `api_reference/datapull_pfaes.py` reprodujeron primero las 10 salidas calculadas fotografiadas. Después, al hacer `mis_date` y `vintage` consistentes con el mes `yyyyMM` de `id_ref`, reprodujeron también las 10 salidas esperadas de cada caso.

| `id_ref` | Corte fotografiado → corte esperado | Únicas diferencias calculada → esperada |
|---|---|---|
| `20260827990757617` | `2026-09-01` → `2026-08-01` | `automovil_max_rch_1m_9c`: `10` → `9` |
| `20260828990758482` | `2026-09-01` → `2026-08-01` | `total_rmx_streak_4m`: `1/73` → `1/72`; `total_rmx_streak_7m`: `7/73` → `7/72`; `automovil_max_rch_1m_9c`: `4` → `3` |
| `20260626990724143` | `2026-07-01` → `2026-06-01` | `total_rmx_streak_4m` y `total_rmx_streak_7m`: `1/102` → `1/101`; `automovil_max_rch_1m_9c`: `3` → `2` |

La causa no está en las funciones de rachas: el corte un mes posterior antepone una `Y` adicional en `align`. Esto incrementa `view`, desplaza una posición el inicio de las rachas y cambia los ratios que dividen entre la longitud del vector. Las rachas ponderadas `rchp` no cambian con esos `Y` iniciales: el carácter añadido vale cero y los pesos de las posiciones originales se conservan porque tanto la longitud como el índice se desplazan en la misma cantidad. Los saldos y el MOP máximo tampoco cambian en estos casos.

Para reconstrucciones históricas no debe fijarse indiscriminadamente `mis_date=2026-09-01`: hay que usar el periodo coherente con el caso. El pipeline deriva `vintage` del prefijo de `id_ref`, mientras `mis_date` viene del parámetro de ejecución; ambos deben revisarse juntos. Las 60 comparaciones (30 contra la salida fotografiada y 30 contra la esperada) coinciden con tolerancia `1e-12`; no fue necesario modificar las reglas de PFAEs.
