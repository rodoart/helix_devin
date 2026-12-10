'''
Script: main_script_appid_arch.py
Descripcion: Generar vectorizacion de variables finales y seleccionar la problacion elegible
Fecha: Marzo 22 2022
Autor: D&A COE banamex
'''

## Librerias pyspark
from pyspark import SparkContext, SparkConf
from pyspark.sql import HiveContext
from pyspark.sql.dataframe import DataFrame
import pyspark.sql.functions as fn
from pyspark.ml.feature import StringIndexer,VectorAssembler
from pyspark.sql.types import IntegerType,DoubleType,ArrayType,StringType
import pyspark

## Librerias python
import random
import pandas as pd
from cytoolz import curry
from cytoolz.functoolz import compose
import re
import argparse

## Argumentos de entrada
parser = argparse.ArgumentParser()
parser.add_argument("--year", type=int, help="Define the year")
parser.add_argument("--pathConfig", type=str, help="Define the path where the Config file is stored Ex: /data/1/gcgaacqmxpysp/acq_mod/mrm_codes/config_files/")
args = parser.parse_args()

## Configuracion del cluster
conf = SparkConf().\
setAppName('vector assembler '+ str(args.year)).\
set('spark.dynamicAllocation.maxExecutors','30').\
set('spark.default.parallelism','20').\
set('spark.sql.shuffle.partitions','60').\
set('spark.executor.instances','25').\
set('spark.executor.cores','8').\
set('spark.executor.memory','50G').\
set('spark.executor.memoryOverhead','12G').\
set('spark.memory.driver','16G').\
set('spark.ui.enabled','false').\
set('spark.yarn.queue','root.cognitive').\
set('spark.ui.port', '2027').\
set('spark.sql.autoBroadcastJoinThreshold','-1')


sc=SparkContext(conf = conf)
sqlContext = HiveContext(sc)

## Cargar variables de configuracion
sc.addPyFile(args.pathConfig +"/config.py")
from config import cons as cons

## Construir paths para lectura y escritura de archivos dentro de hadoop
anio            = str(args.year)
keep            = ["numcliente","vintage_date","v_application_id"]
path_processed  = cons["PATH_PROCESSED"] + "/intl/" + anio
path_arch_data  = cons["PATH_FEATURES"] + "/arch_data/sources/intl/" + anio
marca_hit       = cons["PATH_PIVOT"] + "/" + anio +"/arquitecturas"

# Seleccionar poblacion elegible al modelo
intl_pull   = sqlContext.read.parquet(path_processed + "/final_output_truncate")
intl_pull   = intl_pull.drop(*["hitIntl","id_seq"])
intl_pull   = intl_pull.withColumnRenamed("vintage","vintage_date")

arq = sqlContext.read.parquet(marca_hit)
arq     = arq.select(['numcliente', 'vintage_date','v_application_id','hitIntl']).distinct()
arq_intl = arq.join(intl_pull,["vintage_date","v_application_id"],how="left")
arq_intl = arq_intl.filter(arq_intl.hitIntl==1)
#arq_intl=arq_intl.withColumnRenamed("vintage_date","vintage") #@KV para cambiar el nombre de la variable
arq_intl.write.mode("overwrite").parquet(path_processed+"/auxiliar/arq_hit")

df_intl  = sqlContext.read.parquet(path_processed+"/auxiliar/arq_hit")

change_type = [el for el in df_intl.columns if el not in [item[0] for item in df_intl.dtypes if item[1].startswith(tuple(['string','double','date']))]]
#for col_name in change_type:
#    df_intl = df_intl.withColumn(col_name, fn.col(col_name).cast('double'))

# 1. Identify columns to cast
cast_set = set(change_type)

# 2. Project all columns at once in a single execution plan step
df_intl = df_intl.select([
    fn.col(c).cast("double").alias(c) if c in cast_set else fn.col(c)
    for c in df_intl.columns
])

final = df_intl
final     = final.fillna(-3)

# Vectorizar variables
colz_all_assemblers = [colu for colu in final.columns if colu not in keep]
colzDF              = sqlContext.createDataFrame(final.dtypes,StringType())
all_assemblers      = VectorAssembler(inputCols=colz_all_assemblers, outputCol='all_features_vector')
final_features_df   = all_assemblers.transform(final)
final_features_df   = final_features_df.drop(*colz_all_assemblers)
final_features_df.write.mode("overwrite").parquet(path_arch_data+"/arch_intl")
