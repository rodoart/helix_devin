'''
Descripcion: Verificar tipo de datos, nombres y generar variables adicionales para el modelo
Parametros:
  * df: insumo principal, tabla tipo dataframe
  * key: Variable de identificador unico, para verificar al cliente
  * path_pivot: Path donde se guardara la tabla pivote (universo de clientes)
Fecha: Marzo 22 2022
Autor: D&A COE banamex
'''

from pyspark.sql.types import IntegerType, StringType, DoubleType
from pyspark.sql.functions import lit, col, lower, to_date, monotonically_increasing_id
from datetime import date as dt
from pyspark.sql.functions import *
from pyspark.sql.types import *

def parse_vars_types(df,key,path_pivot,anio):
    ## Tipos de datos de entrada que necesita el modelo
    vars_type_dict = {
        'datos_Demograficos':'string',
        'id_con':'string',
        'typ_cr':'string',
        'val_cr_lmt':'double',
        'amt_curr_remn':'double',
        'dt_canc':'date',
        'nm_grntor':'string',
        'dt_open':'date',
        'amt_max_cr':'double',
        'amt_pymt':'double',
        'amt_out_dt_remn':'double',
        'dt_lst_buy':'date',
        'no_pymt_freq':'string',
        'pymts_hist':'string',
        'dt_rcnt_pymt_hist':'date',
    }

    ## Columnas a minusculas
    to_lower_cols = {c:c.lower() for c in df.columns}
    df = df.select([col(c).alias(to_lower_cols.get(c, c)) for c in df.columns])

    ## Verificacion tipo de datos
    for x in df.dtypes:
        if x[0] in vars_type_dict:
            if vars_type_dict[x[0]] != x[1]:
                if x[0] == 'datos_Demograficos':
                    df = df.withColumn(x[0],col(x[0]).cast(StringType()))
                if x[0] == 'id_con':
                    df = df.withColumn(x[0],col(x[0]).cast(StringType()))
                if x[0] == 'typ_cr':
                    df = df.withColumn(x[0],col(x[0]).cast(StringType()))
                if x[0] == 'val_cr_lmt':
                    df = df.withColumn(x[0],col(x[0]).cast(DoubleType()))
                if x[0] == 'amt_curr_remn':
                    df = df.withColumn(x[0],col(x[0]).cast(DoubleType()))
                if x[0] == 'dt_canc':
                    df = df.withColumn(x[0],to_date(col(x[0]),'yyyy-MM-dd'))
                if x[0] == 'nm_grntor':
                    df = df.withColumn(x[0],col(x[0]).cast(StringType()))
                if x[0] == 'dt_open':
                    df = df.withColumn(x[0],to_date(col(x[0]),'yyyy-MM-dd'))
                if x[0] == 'amt_max_cr':
                    df = df.withColumn(x[0],col(x[0]).cast(DoubleType()))
                if x[0] == 'amt_pymt':
                    df = df.withColumn(x[0],col(x[0]).cast(DoubleType()))
                if x[0] == 'amt_out_dt_remn':
                    df = df.withColumn(x[0],col(x[0]).cast(DoubleType()))
                if x[0] == 'dt_lst_buy':
                    df = df.withColumn(x[0],to_date(col(x[0]),'yyyy-MM-dd'))
                if x[0] == 'no_pymt_freq':
                    df = df.withColumn(x[0],col(x[0]).cast(StringType()))
                if x[0] == 'pymts_hist':
                    df = df.withColumn(x[0],col(x[0]).cast(StringType()))
                if x[0] == 'dt_rcnt_pymt_hist':
                    df = df.withColumn(x[0],to_date(col(x[0]),'yyyy-MM-dd'))

    ## Crear id_seq (AJUSTE KV)
    df_aux = df.select(key,"vintage").distinct()
    #df_aux = df_aux.withColumn("id_seq",monotonically_increasing_id())\
    df_aux = df_aux.withColumnRenamed(key,key+"_aux")\
        .withColumnRenamed("vintage","vintage_aux")

    alias_df = "a." + str(key)
    alias_df_aux = "b." + str(key) + "_aux"

    df = df.alias("a").join(df_aux.alias("b"), col(alias_df) == col(alias_df_aux), "left").drop(str(key) + "_aux",
        "vintage_aux")

    ## Crear fecha de aplicacion con base a la fecha en que se ejecuta el proceso
    #today = dt.today()
    #today = today.strftime("%Y-%m") + "-01"
    today="{0}-{1}-01".format(anio[0:4],anio[4:6])

    ## Renombre de variables
    df = df.withColumnRenamed("val_cr_lmt","amt_cr_lmt")\
        .withColumnRenamed(key,"id_ref")\
        .withColumn("mis_date", to_date(lit(today), 'yyyy-MM-dd'))

    ## Crear tabla pivote con universo de clientes
    pivot = df_aux.withColumn("numcliente",monotonically_increasing_id())\
        .withColumnRenamed(str(key) + "_aux","v_application_id")\
        .withColumnRenamed("vintage_aux","vintage")\
        .select("numcliente","vintage","v_application_id")

    pivot.write.mode("overwrite").parquet(path_pivot)

    return(df)
