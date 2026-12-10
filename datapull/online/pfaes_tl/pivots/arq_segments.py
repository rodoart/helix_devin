'''
Script: arq_segments.py
Descripcion: Generar bander hitIntl con el fin de revisar si el cliente es elegible a ser scoreado
Fecha: Marzo 22 2022
Autor: D&A COE banamex
'''

## Librerias pyspark
from pyspark.sql import Window
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark import SparkContext, SparkConf
from pyspark.sql import SparkSession, HiveContext

## Librerias python
import argparse

## Argumentos de entrada
parser = argparse.ArgumentParser()
parser.add_argument("--year", type=str, help="Define the year")
parser.add_argument("--pathConfig", type=str, help="Define the path where the Config File is stored Ex: /data/1/gcgaacqxpysp/acq_mod/mrm_codes/config_files/")
args = parser.parse_args()

## Configuracion del cluster
conf = SparkConf().\
    setAppName('Clientes segmentacion without performance '+ str(args.year)).\
    set('spark.dynamicAllocation.maxExecutors','30').\
    set('spark.default.parallelism','20').\
    set('spark.sql.shuffle.partitions','60').\
    set("spark.executor.instances","25").\
    set("spark.executor.cores","8").\
    set("spark.executor.memory","12G").\
    set("spark.yarn.executor.memoryOverhead","4G").\
    set("spark.memory.driver","2G").\
    set("spark.ui.enabled","false").\
    set("spark.yarn.queue","root.datalabs").\
    set("spark.ui.port", "2027").\
    set("spark.sql.autoBroadcastJoinThreshold","-1")

sc=SparkContext.getOrCreate(conf = conf)
sqlContext=HiveContext(sc)

## Cargar variables de configuracion
sc.addPyFile(args.pathConfig +"/config.py")
from config import cons as cons

## Importar funciones creadas por D&A Banamex
sc.addPyFile(cons["SEGMENTACION_PATH"])
import segmentacion as segm

## Construir paths para lectura y escritura de archivos dentro de hadoop
anio = str(args.year)
path_pivot = cons["PATH_PIVOT"] + "/" + anio + "/" + cons["NAME_PIVOT"]
path_ntl = cons["PATH_FEATURES"] + "/historic/intl/" + anio + "/intl_collect"
path_processed = cons["PATH_PIVOT"] + "/" + anio

## Lectura de inputs
pivot  = sqlContext.read.parquet(path_pivot)
intl   = sqlContext.read.parquet(path_ntl)

## Creacion de bandera hitIntl
df_marcas = segm.clientesBanderas(df_pivot=pivot,intl=intl,path=path_processed,output_name="arquitecturas",
    sqlContext=sqlContext)
