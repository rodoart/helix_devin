'''
Script: 1_intl_main_script_appLevel.py
Descripcion: Se crean las variables del modelo relacionadas al historial de pagos y variables agrupadas
Fecha: Marzo 22 2022
Autor: D&A COE banamex
'''

## Librerias pyspark
from pyspark import SparkContext, SparkConf
from pyspark.sql import HiveContext
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.functions import *

## Librerias python
from cytoolz import curry
from cytoolz.functoolz import compose
import argparse

## Argumentos de entrada
parser = argparse.ArgumentParser()
parser.add_argument("--year", type=int, help="Define the year")
parser.add_argument("--pathConfig", type=str, help="Define the path where the Config File is stored Ex: /data/1/gcgaacqxpysp/acq_mod/mrm_codes/config_files/")
args = parser.parse_args()

## Configuracion del cluster
conf = SparkConf().setAppName('INTL Full Total Productos '+str(args.year))\
    .set('spark.yarn.queue','root.cognitive')\
    .set('spark.dynamicAllocation.maxExecutors',"600")\
    .set('spark.default.parallelism','500').set("spark.sql.shuffle.partitions",'500')\
    .set("spark.executor.instances","25").set("spark.executor.cores","6")\
    .set("spark.executor.memory","20g").set("spark.yarn.executor.memoryOverhead", "2000m")\
    .set("spark.driver.memory","50g")

sc=SparkContext(conf = conf)
sqlContext = HiveContext(sc)

## Cargar variables de configuracion
sc.addPyFile(args.pathConfig +"/config.py")
from config import cons as cons

## Importar funciones creadas por D&A Banamex
sc.addPyFile(cons["PAYMENTS_H_PATH"])
sc.addPyFile(cons["INTL_PULL_APP_LEVEL_PATH"])
import payments_h as pyh
import intl_pull_appLevel as intllib

## Construir paths para lectura y escritura de archivos dentro de hadoop
path_collect  = cons["PATH_HISTORIC"] +"/intl/"+ str(args.year)
path_processed = cons["PATH_PROCESSED"] +"/intl/"+ str(args.year)
path_full    = path_processed+"/aggregate/features_full"
path_product = path_processed+"/aggregate/features_product"
path_pull    = path_processed+"/aggregate/intl_pull"

## Lectura inputs
intl       = sqlContext.read.parquet(path_collect+"/intl_collect")
intl = intl.toDF(*[c.lower() for c in intl.columns])

if intl.select("vintage").dtypes[0][1]!="date":
    from pyspark.sql.functions import *
    from pyspark.sql.types import *
    intl = intl.withColumn("vintage_int",col("vintage").cast(IntegerType()))
    intl = intl.withColumn("vintage_int",concat(col("vintage_int"),lit("01")))
    intl = intl.withColumn("vintage_date", to_date(regexp_replace(col("vintage_int"), "(\\d{4})(\\d{2})(\\d{2})",
        "$1-$2-$3")))
    intl = intl.withColumnRenamed("v_cin","numcliente")
    intl = intl.withColumnRenamed("vintage","vtg")
    intl = intl.withColumnRenamed("vintage_date","vintage")
dict_mp={"X":0,"0":0,"D":0,"U":-1,"Y":0,"R":0}

## Construccion de variables por cliente del historial de pagos
pipe_full = compose(*reversed([
    pyh.idref_unique(sqlContext=sqlContext,path=path_full),
    pyh.full_vector(payment="pymts_hist",gap=0,dict_mp=dict_mp,view="",sqlContext=sqlContext,path=path_full),
    pyh.rmax_streak(payment="full_vector",dict_mp=dict_mp,include_num=1,sqlContext=sqlContext,path=path_full),
    pyh.streak_weight_search(payment="full_vector",dict_mp=dict_mp,sqlContext=sqlContext,path=path_full),
    pyh.max_mop(payment="full_vector",dict_mp=dict_mp,view=24,full=1,period=3,sqlContext=sqlContext,path=path_full),
    pyh.search_last_mop(payment="full_vector",sqlContext=sqlContext,path=path_full),
    pyh.streak_first_search(payment="full_vector",dict_mp=dict_mp,view=24,mops="",consecutive=3,
        sqlContext=sqlContext,path=path_full),
    pyh.flag_full(payment="full_vector",mops="",exclusions=0,sqlContext=sqlContext,path=path_full),
    pyh.datapull_pivot_intl(exclusiones=['id_ref', 'vintage','Category','full_vector'],sqlContext=sqlContext,
        path=path_full)
]))

pipe_full=pipe_full(intl)

## Construccion de variables a nivel producto del historial de pagos
pipe_product = compose(*reversed([
    pyh.idref_unique(sqlContext=sqlContext,path=path_product),
    pyh.align(payment="pymts_hist",gap=0,view="",sqlContext=sqlContext,path=path_product),
    pyh.reduce(payment="align_payment"),
    pyh.fill_reciente(payment="align_payment",sqlContext=sqlContext,path=path_product),
    pyh.reduce(payment="fill_payment"),
    pyh.rmax_streak(payment="fill_payment",dict_mp=dict_mp,include_num=1,sqlContext=sqlContext,path=path_product),
    pyh.streak_weight_search(payment="fill_payment",dict_mp=dict_mp,sqlContext=sqlContext,path=path_product),
    pyh.max_mop(payment="fill_payment",dict_mp=dict_mp,view=24,full=1,period=3,sqlContext=sqlContext,
        path=path_product),
    pyh.search_last_mop(payment="fill_payment",sqlContext=sqlContext,path=path_product),
    pyh.streak_first_search(payment="fill_payment",dict_mp=dict_mp,view=24,mops="",consecutive=3,
        sqlContext=sqlContext,path=path_product),
    pyh.flag_full(payment="fill_payment",mops="",exclusions=0,sqlContext=sqlContext,path=path_product),
    pyh.behavior(sqlContext=sqlContext,path=path_product),
    pyh.datapull_pivot_intl(exclusiones=['id_ref', 'vintage','Category'],sqlContext=sqlContext,path=path_product)
]))

pipe_product=pipe_product(intl)
id_ref = pyh.idref_unique(df=intl,sqlContext=sqlContext,path=path_pull)

## Ajuste @KV - Incluir mas variables de la fuente de INTL
## Construccion de variables agrupadas - Se separa porque no permite la funcion mas de 255 variables
intl_agg_val1 = intllib.agg_intl1(id_ref)
intl_agg_val2 = intllib.agg_intl2(id_ref)

# Join de la contruccion de las variables agrupadas
intl_agg_val1.createOrReplaceTempView("intl_agg1")
intl_agg_val2.createOrReplaceTempView("intl_agg2")

intl_agg_val=sqlContext.sql("select t1.*,t2.* \
    from intl_agg1 t1\
    left join intl_agg2 t2 on t1.id_ref=t2.id_ref2 AND t1.id_seq=t2.id_seq2 AND t1.vintage=t2.\
    vintage2")

# Eliminar columnas repetidas
intl_agg_val = intl_agg_val.drop('id_ref2','id_seq2','vintage2','sdo_vig_cliente2')

intl_agg_val.write.mode("overwrite").parquet(path_pull+"/final_output")
