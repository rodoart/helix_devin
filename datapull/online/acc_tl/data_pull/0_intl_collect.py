'''
Script: 0_intl_collect.py
Description: Script donde se manda a llamar el input y se parsea conforme las necesidades del modelo.
Fecha: Marzo 2 2022
Autor: D&A COE banamex
'''

## Librerias pyspark
from pyspark import SparkContext, SparkConf
from pyspark.sql.dataframe import DataFrame
from pyspark.sql import HiveContext
from pyspark.sql.functions import *
from pyspark.sql import functions as F
from pyspark.sql.types import StringType
from pyspark.sql.functions import regexp_replace

## Liberias python
import argparse

## Argumentos de entrada
parser = argparse.ArgumentParser()
parser.add_argument("--year", type=int, help="Define the year")
parser.add_argument("--pathConfig", type=str, help="Define the path where the Config File is stored Ex: /data/1/gcgaacqxpysp/acq_mod/mrm_codes/config_files/")
args = parser.parse_args()

## Configuracion del cluster
conf = SparkConf().setAppName('INTL_Collect_'+str(args.year))\
    .set('spark.dynamicAllocation.maxExecutors',"600")\
    .set('spark.default.parallelism','500').set("spark.sql.shuffle.partitions",'500')\
    .set("spark.executor.instances","25").set("spark.executor.cores","6")\
    .set("spark.executor.memory","20g").set("spark.yarn.executor.memoryOverhead", "2000m")\
    .set('spark.yarn.queue','root.cognitive')\
    .set("spark.driver.memory","50g")\
    .set("spark.sql.autoBroadcastJoinThreshold","-1")
    
sc=SparkContext(conf = conf)
sqlContext = HiveContext(sc)

## Cargar variables de configuracion
sc.addPyFile(args.pathConfig +"/config.py")
from config import cons as cons

## Importar funciones creadas por D&A Banamex
sc.addPyFile(cons["PARSE_VARS_PATH"])
import parse_vars as pv


## Construir paths para lectura y escritura de archivos dentro de hadoop
anio            = str(args.year)
path_collect    = cons["PATH_HISTORIC"] + "/intl/" + anio + "/intl_collect"
path_pivot      = cons["PATH_PIVOT"] + "/" + anio + "/" + cons["NAME_PIVOT"]
intl_table      = cons["NAME_TABLE"]



# Lectura del input de los modelos 




df_ini = sqlContext.read.table(intl_table)
df_ini.createOrReplaceTempView("dfTemporalINTL")

df_ini = sqlContext.sql("select concat(id_ref,'_',id_seq) as datos_Demograficos, concat(id_ref,'_',id_seq) as ref_oper, * from dfTemporalINTL")
df_ini = df_ini.withColumn("vintage",substring(col("id_ref"),1,6))
df_ini = df_ini.withColumn("v_application_id", concat(col("id_ref"),lit("_"),col("id_seq")).cast(StringType()))
df_ini = df_ini.withColumn("numcliente",concat(col("id_ref"),lit("_"),col("id_seq")).cast(StringType()))
df_ini = df_ini.withColumn("vintage2",regexp_replace(col("vintage"), "-",""))
df_ini = df_ini.drop("vintage")
df_ini = df_ini.withColumnRenamed("vintage2", "vintage")



from pyspark.sql.functions import *
from pyspark.sql.types import *
df_ini = df_ini.withColumn("vintage_int",col("vintage").cast(IntegerType()))
df_ini = df_ini.withColumn("vintage_int",concat(col("vintage_int"),lit("01")))
df_ini = df_ini.withColumn("vintage_date", to_date(regexp_replace(col("vintage_int"), "(\\d{4})(\\d{2})(\\d{2})",
    "$1-$2-$3")))
df_ini = df_ini.withColumnRenamed("vintage","vtg")
df_ini = df_ini.withColumnRenamed("vintage_date","vintage")

print(df_ini.select("vintage", "v_application_id").show())

## Crear id_seq
df_ini = df_ini.select("datos_Demograficos","id_seq","v_application_id","numcliente","id_acct","id_bsunit",
    "id_bur","id_rgst_seq","ind_cntl_grp","no_acct","typ","id_obsvn","id_grntor","nm_grntor","ind_resp",
    "id_con","id_ccy","typ_cr","no_pymts","no_pymt_freq","ind_curr_mop","ind_wrst_mop_24_mth","dt_open",
    "dt_lst_pymt","dt_lst_buy","dt_canc","dt_rpt","dt_bur_upd","dt_rcnt_pymt_hist","dt_oldest_pymt_hist",
    "dt_reman_zero","dt_morosity","dt_calification","amt_morosity","ind_hist_mop","no_days_late_hist_mop",
    "no_upd_mth","no_mth_lst_pymt","amt_max_cr","val_actv","amt_pymt","amt_curr_remn","amt_actl_remn",
    "amt_out_dt_remn","amt_remn_029","amt_remn_059","amt_remn_089","amt_remn_119","amt_remn_179","amt_remn_180",
    "ind_cash_pymt","ind_take","ind_give","ind_broke","ind_cr_lmt_mn","amt_pymt_mn","amt_curr_remn_mn",
    "amt_actl_remn_mn","amt_out_dt_remn_mn","amt_max_cr_mn","amt_bad_late_mn","val_cr_lmt","val_amt_pymt",
    "val_curr_remn","val_actl_remn","val_out_dt_remn","amt_max_cr_val","amt_bad_late_val","no_out_dt_pymts",
    "pymts_hist","no_lates_6_mth","no_lates_12_mth","no_lates_24_mth","antiquity","tm_lmt","ind_acct_use",
    "rate_exch","ind_challenged","amt_avg_pymt","desc_wrnt","ind_obsvns","no_6_mth_1_pdue","no_12_mth_1_pdue",
    "no_24_mth_1_pdue","no_6_mth_2_pdue","no_12_mth_2_pdue","no_24_mth_2_pdue","no_6_mth_over_2_pdue",
    "no_12_mth_over_2_pdue","no_24_mth_over_2_pdue","ind_precalification","ind_calification","ind_sta","dt_mdfy",
    "mis_date","ref_oper","vintage")
#df_ini = df_ini.distinct()
#df_ini = df_ini.toDF(*[c.lower() for c in df_ini.columns])

# Parser, modifica tipos de variables y agrega id_seq + vintage
df_ini = pv.parse_vars_types(df_ini,"datos_Demograficos",path_pivot, anio)
#df_ini = df_ini.withColumn('id_ref', col('id_ref').cast(StringType()))

df_ini.write.mode("overwrite").parquet(path_collect)
