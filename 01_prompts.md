# Prompts para IA

## Fotos originales

Necesito que revises las fotos de tmp y siguiendo la estructura de las carpetas --algunas de las cuales terminan en una extensión-- extraigas los códigosde sas. Replica la estructura en el proyecto actual y al finalizar borra las fotos. Las fotos están acostadas y son de la terminal de VScode

## Descripción del proyecto

Helix es un modelo de ensemble de créditos ya entrenado que utiliza los siguientes modelos:

- Online
	- DnB
	- PFAEs
	- Accionistas
	
- Batch
	- Débito
	- Crédito
	
El modelo ya se usa actualmente, pero se quiere hacer una API, se desconoce que lenguaje de programación está la API.

La parte de los archivos pre-entrenados, los modelos batch no te los compartiré, puesto que tu tarea es unicamente consiste en trabajar con los modelos online.

En @model_var_reference viene una lista de las variables finales usadas en los modelos. Por ahora nos concentramos en aquellos que se usan en SAS aunque también trabajaremos después en los que dicen Datapull. El código del datapull funciona en Pyspark de python, pero de momento nos concentramos en SAS.

Tu primer tarea es hacer una descripción detallada que documentes en archivos markown en una nueva carpeta notebook en la raíz del proyecto. Necesito que leas los arhivos de SAS de donde surgen las variables finales.

- Documenta bien los insumos y archivos de salida.
- Paramétros que estén hardcodeados
- Descripción detallaa de las etapas de SAS, enfocandose en posibles problemas para una API online o sugerencias.

La segunda tarea es simular .csvs de insumo, con unos 15 registros dado lo que aprendiste de los códigos,

La tercer tarea es crear códigos de python que se utilizarán para entregar al equipo de API que simulan cada una de las tranformaciones requeridas para llegar a la variable inal.
- Estos códigos no son finales, son una especie de código en lenguaje común (python) para que el equipo de API pueda entender y recrearlos en el que elijan. deben ser lo más claro posible, y tener casteo etc.
- Cada variable final de SAS debe tener una funcion de este estilo:
	- rows es una lista de diccionarios, cada diccionario es una entrada para la misma id_ref. la idea es que para un mismo id_ref se apliquen las multiples tranformaciones a toos los elementos de ese id_ref de cliente.
	- Es importante intentar que todo lo de SAS provenga de una sola tabla. si se necesitan más tablas, puedes tener rows_1, rows_2, etc. Si se hacen operaciones equivalentes a join de sql, etc pon el equivalente comentado y simple en el docstring de la funcion de la tabla intermedia.
	
	- la key de las tablas es:
		- id_ref: 202112317990049362 
		- id_seq: 73763953
	- id_ref empieza con la fecha en que se está llamando a la API en formato yyyymmdd

´´´python
def calculate_var_final(rows:List[Dict[str, ...]]) -> float:
	def num(v):
		try:
			return float(v)
		except (TypeError, ValueError):
			return 0.0
	def s(v):
		return(v or "").strip().upper()
	return sum(num(r.get('example_column')) for r in rows)
	
´´´

## Online INTL

Necesito que ahora proceses las fotos de la parte online en @tmp. Las instrucciones son similares.

- Gira las imagenes si es necesario.
- Conserva estructura de directorios y extensiones.
- Borra al final las fotos.

hay que tratar cada source por separado.
- pfaes_tl en @tmp/datapull/pfaes_tl vienen los archivos tal cual.
- acc_tl en @tmp/datapull/acc_tl solo vienen las diferencias, asume que todo es igual a pafaes_tl salvo las fotos que indican como son las diferencias. También, una vez extraido el texto cambia dp_tl por dp_tl_acc y pfaes por acc en todos los archivos de acc_tl.

## Online Datapull tl vars


En @model_var_reference viene una lista de las variables finales usadas en los modelos. Por ahora nos concentramos en aquellos que se usan en Python  los que dicen Datapull. 

Tu primer tarea es hacer una descripción detallada que documentes en archivos markown en una nueva carpeta notebook en la raíz del proyecto. Necesito que leas los arhivos de python de donde surgen las variables finales.

- Documenta bien los insumos y archivos de salida.
- Paramétros que estén hardcodeados
- Descripción detallaa de las etapas de SAS, enfocandose en posibles problemas para una API online o sugerencias.

La segunda tarea es simular .csvs de insumo, con unos 15 registros dado lo que aprendiste de los códigos,

Asegurate que los documentos .md estén correctos con las nuevas variales

Ya corregí B1, B2 y B3.
- B1. Correcto es con !=
- B2. Correcto también es df_truncate en lugar de truncate.
- B3. Ya agregué la parte inicial de los archivos @datapull/online/acc_tl/data_pull/0_intl_collect.py y @datapull/online/pfaes_tl/data_pull/0_intl_collect.py (revisa que todo este correcto con este cambio)

La tercer tarea es crear códigos de python que se utilizarán para entregar al equipo de API que simulan cada una de las tranformaciones requeridas para llegar a la variable final, como habíamos hecho con SAS, pero deja muy claro que estas variables son del datapull tl. recuerda la sintaxis de def calculate_var_final. Es como la vez pasada pero ahora con lo de Python.
-
## Dudas de SAS

Nuevamente subí fotos de la pantalla a la carpeta @tmp extrae el texto como ya sabes.

- Contienen los dos archivos faltantes de SAS
- respuestas.txt respuestas a algunas de las preguntas.


Ve si estas respuestas y los archivos ya satisfacen tus dudas. Si sí, corrige los archivos de python que estaban pendientes.

