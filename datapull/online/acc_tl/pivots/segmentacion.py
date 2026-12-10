'''
Descripcion: Generar bandera hitIntl con el fin de revisar si el cliente es elegible a ser scoreado
Fecha: Marzo 22 2022
Autor: D&A COE banamex
'''

from pyspark.sql import Window
import pyspark.sql.functions as fn
from pyspark.sql.types import IntegerType

def clientesBanderas(df_pivot,intl,path,output_name,sqlContext):
    from pyspark.sql.functions import year, month,substring,when,lit,max
    pivot_ = df_pivot.select('numcliente', 'vintage', 'v_application_id')
    pivot_ = pivot_.withColumn("vintage_date",pivot_.vintage)
    pivot_ = pivot_.withColumn("vtg",(year(pivot_.vintage)*100+month(pivot_.vintage)))
    #------------------------------------------------------ Marcas
    #------------------------------ Auxiliar Bandera Hit
    pivot_date=pivot_.select("vintage","v_application_id","vtg").distinct()
    # Duplicados por id_ref
    cuentas = Window.partitionBy("id_ref","vintage")
    intl = intl.withColumn("UnQ_min_id_seq", fn.min("id_seq").over(cuentas))
    intl = intl.filter(intl.UnQ_min_id_seq==intl.id_seq)
    # Months on books
    intlJ = intl.join(pivot_date, df_pivot.v_application_id == intl.id_ref, how="left").drop(intl.vintage)
    intlJ=intlJ.withColumn("date_rep",(year(intlJ.dt_open)*100+month(intlJ.dt_open)))
    intlJ=intlJ.withColumn("date_vtg",intlJ.vtg)
    intlJ=intlJ.withColumn("aux_mob",substring(intlJ.date_vtg,1,4)-substring(intlJ.date_rep,1,4))
    intlJ=intlJ.withColumn("mob",intlJ.date_vtg-intlJ.date_rep-(lit(88)*intlJ.aux_mob)-lit(0))
    agg = Window.partitionBy("id_ref","vintage")
    # RG49392 Posible problema
    intlJA = intlJ.groupBy("id_ref", "vintage").agg(max("mob").alias("maxmob"))
    intlJA = intlJA.withColumn("hitIntl", when(intlJA.maxmob==3, 1).otherwise(0))  ## AJUSTE-KV
    intlJA = intlJA.withColumn("prehit", lit(1)).select("hitIntl", "prehit", "id_ref", "vintage")
    intlJA= intlJA.withColumnRenamed("id_ref","v_application_id")
    print(intlJA.columns)
    #------------------------------------- Bandera Hit INTL
    join = pivot_.join(intlJA, ["v_application_id","vintage"], how="left")
    joinINTLS = join.select('numcliente', 'vintage_date', 'hitIntl', 'prehit').distinct()
    joinINTLSA = joinINTLS.groupBy('numcliente', 'vintage_date').agg(max("hitIntl").alias("hitIntl"), max("prehit").
        alias("prehit"))
    joinINTLSA.write.mode("overwrite").parquet(path+"/auxiliar/banderas/clientesHit")

    intl = sqlContext.read.parquet(path+"/auxiliar/banderas/clientesHit")
    clientes = pivot_.select('numcliente', 'vintage', 'v_application_id').withColumnRenamed("vintage","vintage_date")
    clientes = clientes.withColumnRenamed("numcliente","numcliente")
    clientes = clientes.join(intl,['numcliente','vintage_date'],"left")
    clientes = clientes.fillna(0,subset=['hitIntl', 'prehit'])
    clientes.write.mode("overwrite").parquet(path+"/"+output_name)
    return()
