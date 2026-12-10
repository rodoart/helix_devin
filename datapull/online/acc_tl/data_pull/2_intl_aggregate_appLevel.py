'''
Script: 2_intl_aggregate_appLevel.py
Descripcion: Se hace la union de los sets de variables creados en el anterior modulo
Fecha: Marzo 22 2022
Autor: D&A COE banamex
'''

## Librerias pyspark
from pyspark import SparkContext, SparkConf
from pyspark.sql import HiveContext
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.functions import lit
import pyspark

## Librerias python
from cytoolz import curry
from cytoolz.functoolz import compose
import argparse
import random

## Argumentos de entrada
parser = argparse.ArgumentParser()
parser.add_argument("--year", type=int, help="Define the year")
parser.add_argument("--pathConfig", type=str, help="Define the path where the Config file is stored Ex: /data/1/gcgaacqmxpysp/acq_mod/mrm_codes/config_files/")
args = parser.parse_args()

## Configuracion del cluster
conf = SparkConf().setAppName('Join for INTL final_output '+str(args.year))\
.set('spark.yarn.queue','root.cognitive')\
.set('spark.dynamicAllocation.maxExecutors','100' )\
.set('spark.default.parallelism','208').set("spark.sql.shuffle.partitions",'208')\
.set("spark.executor.instances","80").set("spark.executor.cores","5")\
.set("spark.executor.memory","20g").set("spark.yarn.executor.memoryOverhead", "2000m")\
.set("spark.driver.memory","6g")

sc=SparkContext(conf = conf)
sqlContext = HiveContext(sc)

## Cargar variables de configuracion
sc.addPyFile(args.pathConfig + "/config.py")
from config import cons as cons

## Importar funciones creadas por D&A Banamex
#sc.addPyFile(cons["LOCAL_PATH"] + "/CreditBuro_INTL/online_pilot_flow/data_pull/payments_h.py")

# sc.addPyFile(cons["MD_INPUTS_PATH"])

import payments_h as pyh
# import md_inputs as md

## Construir paths para lectura y escritura de archivos dentro de hadoop
table_name      = "intl"
path_processed  = cons["PATH_PROCESSED"] +"/intl/"+ str(args.year)
path_full       = path_processed+"/aggregate/features_full/Payment_Hist"
path_product    = path_processed+"/aggregate/features_product/Payment_Hist"
path_pull       = path_processed+"/aggregate/intl_pull/final_output"

## Lectura y union de variables finales
rand_nbr    = random.randint(1,1000000)
product = sqlContext.read.parquet(path_product)
product = product.withColumnRenamed("id_ref","v_application_id")
product = product.withColumnRenamed("vintage","vintage_date")
product = product.fillna(-3)

full = sqlContext.read.parquet(path_full)
full = full.withColumnRenamed("id_ref","v_application_id")
full = full.withColumnRenamed("vintage","vintage_date")
full = full.fillna(-3)
full = full.drop("Total_full_vector")

intl_pull=sqlContext.read.parquet(path_pull)
intl_pull=intl_pull.withColumnRenamed("vintage","vintage_date")
intl_pull=intl_pull.withColumnRenamed("id_ref","v_application_id")

final = intl_pull.join(product,["vintage_date","v_application_id"],how="left")
final.write.mode("overwrite").parquet(path_processed+"/auxiliar/product_full")
final = sqlContext.read.parquet(path_processed+"/auxiliar/product_full")

finalP = final.join(full,["vintage_date","v_application_id"],how="left")
finalP = finalP.toDF(*[c.lower() for c in finalP.columns])
finalP.write.mode("overwrite").parquet(path_processed+"/final_output_full")
#########################rellenar columnas
faltantes#############################################
#leer parquet de array features
dffinal = sqlContext.read.parquet(path_processed+"/final_output_full")

#Traer array de variables esperadas en el array features
#varz_source = md.get_md_vars("intl")

#Lista columnas de features
features_list=dffinal.columns

#Iteracion por cada elemento de la lista de md
#for item in varz_source:
#    if(item not in features_list):
#        dffinal=dffinal.withColumn(str(item),lit(0))


dffinal = dffinal.toDF(*[c.lower() for c in dffinal.columns])

dffinal.write.parquet(path_processed+"/final_output_full_all_var")
################################################################################

# Truncar a 6 decimales
#df_intl   = sqlContext.read.parquet(path_processed+"/final_output_full")
df_intl   = sqlContext.read.parquet(path_processed+"/final_output_full_all_var")
to_trunc  = ['antq_firstcred_y','pctg_open_microfinanciera','comunicaciones_max_rmx_streak_1m',
'comunicaciones_max_rmx_streak_3m','lineacred_max_rmx_streak_1m','lineacred_max_rmx_streak_5m',
'microfinanciera_max_rmx_streak_1m','pctg_pymt_microfinanciera','pctg_sdo_vig_personal','personal_min_rmx_streak_1m',
'tdc_rev_max_rmx_streak_1m','tdc_rev_max_rmx_streak_2m','tdc_rev_max_rmx_streak_3m','total_rcho_1m','total_rcho_2m',
'total_rcho_3m','total_rcho_5m','util_bienes_raices','util_comunicaciones','util_lineacred','util_nomina',
'util_personal','util_tdc','util_tdc_rev']
intl_trunc = pyh.df_truncate(df_intl,to_trunc,3)
intl_trunc.write.mode("overwrite").parquet(path_processed+"/final_output_truncate")
