'''
Descripcion: Se crean variables con base al historial de pagos
Fecha: Marzo 22 2022
Autor: D&A COE banamex
'''

## Librerias pyspark
from pyspark.sql.functions import udf
from pyspark.sql.functions import substring,regexp_replace
from pyspark.sql.functions import col, expr, when,avg,concat_ws,floor,datediff, concat, lit,max
from pyspark.sql.functions import year, month, dayofmonth
from pyspark.sql.functions import *
from pyspark.sql.types import IntegerType,DoubleType,ArrayType,StringType
from pyspark.sql import Window
import pyspark.sql.functions as fn

## Librerias python
import re
from cytoolz import curry
from cytoolz.functoolz import compose
import subprocess

#------------------------------------------------------------------
#--------------------------- Historial de pagos

def val_value(value,dict_mp):
    if value in ['0', '1', '2', '3', '4', '5', '6', '7', '8', '9']:
        return int(value)
    else:
        value=dict_mp[value]
        return value

@curry
def idref_unique(df,sqlContext,path):
    cuentas = Window.partitionBy("id_ref","vintage")
    df = df.withColumn("UnQ_min_mis_date", fn.min("mis_date").over(cuentas))
    df = df.withColumn("UnQ_min_id_seq", fn.min("id_seq").over(cuentas))
    df = df.filter((df.UnQ_min_mis_date==df.mis_date) & (df.UnQ_min_id_seq==df.id_seq))
    df = write_aux(df,path,"idref_unique",sqlContext)
    priiint("Termina Unique")
    return(df)

@curry
def reduce(df,payment):
    df=df.filter(expr(payment+" is not null and "+payment+"!=''"))
    return(df)

@curry
def fill_reciente(df,payment,sqlContext,path):
    def udf_fill_recient(payment):
        replace_ant=0
        full=""
        if payment=="X"*len(payment):
            return ''
        else:
            for month in range(len(payment)):
                if month==0 and payment[month]=="X":
                    for disp in range(len(payment))[1:]:
                        if payment[disp]!="X":
                            replace=payment[disp]
                            break
                    replace_ant=replace
                    print("replace_ant_0",replace_ant)
                else:
                    if payment[month]=="X":
                        replace= payment[month-1]=="X" and replace_ant or payment[month-1]
                        print("loop",month," ",replace)
                    else:
                        replace=payment[month]
                replace_ant=replace
                full+=replace
            return(full)
    sqlContext.udf.register("udf_fill_recient", udf_fill_recient, StringType())
    df.createOrReplaceTempView("data_temp_fill")

    df_=sqlContext.sql("select *,udf_fill_recient("+payment+") as fill_payment from data_temp_fill")
    df_=write_aux(df_,path,"fill_reciente",sqlContext)
    priiint("Termina Fill")
    return(df_)

@curry
def align(df,payment,gap,view,sqlContext,path):
    df=df.withColumn("date_rep",(year(df.dt_rcnt_pymt_hist)*100+month(df.dt_rcnt_pymt_hist)))
    df=df.withColumn("date_vtg",(year(df.vintage)*100+month(df.vintage)))
    df=df.withColumn("aux_mob",substring(df.date_vtg,1,4)-substring(df.date_rep,1,4))
    df=df.withColumn("mob",df.date_vtg-df.date_rep-(lit(88)*df.aux_mob)-lit(gap))
    df=df.drop("aux_mob")
    df=df.withColumn("mob",col("mob").cast(IntegerType()))
    #df_casted = df.withColumn("amount_int", col("amount").cast(IntegerType()))
    #df=df.mob.cast(IntegerType)

    def udf_align(payment,mob):
        if payment is None or mob is None:
            return None
        elif len(payment)==0 or mob is None:
            return None
        else:
            if mob<0:
                payment_=payment[-mob:len(payment)]
            else:
                payment_="Y"*int(mob)+payment
            return(payment_)

    udf_align = udf(udf_align,StringType())

    df=df.withColumn("align_payment", udf_align(col(payment),"mob"))
    if view!="":
        df=df.withColumn("align_payment",substring(df.align_payment,1,view))
    #correcciones
    #df = df.withColumn("align_payment",when(df.align_payment=="Y"*view,None).otherwise(df.align_payment))
    df = df.withColumn('align_payment', regexp_replace('align_payment', '-', ''))
    df = df.withColumn('align_payment', regexp_replace('align_payment', ' ', ''))

    cols=["date_rep","date_vtg","mob"]
    df = df.drop(*cols)
    df = category_intl(df)
    df = df.select("id_ref","vintage","dt_rcnt_pymt_hist","pymts_hist","align_payment","Category")
    df = df.withColumn("view",expr("length(align_payment)"))
    df_=write_aux(df,path,"align_view",sqlContext)
    priiint("Termina Alineacion")
    return(df_)

#------------------------------------------------------------------
#--------------------------- Razon de consecutivo maximo
@curry
def rmax_streak(df,payment,dict_mp,include_num,sqlContext,path):
    print("--------------------------- Razon de consecutivo maximo ")
    df.createOrReplaceTempView("data_temp")

    def udf_max_streak(pay,mop):
        max_=0
        unos=0
        if pay is None:
            return None
        elif len(pay)==0:
            return None
        else:
            for i in range(len(pay)):
                input_mop=val_value(pay[i],dict_mp)
                if(input_mop==mop):
                    unos+=1
                    if(unos>max_):
                        max_=unos
                else:
                    unos=0
            rt=max_
        return rt
    sqlContext.udf.register("udf_max_streak", udf_max_streak, StringType())

    cons="select *,"+\
        ",".join([" udf_max_streak("+payment+","+str(mop)+")*1 as mx_streak_"+str(mop)+"m" for mop in range(8)[1:]])+\
        " from data_temp"
    df_=sqlContext.sql(cons)
    df_=write_aux(df_,path,"num_max_streak",sqlContext)
    df_.createOrReplaceTempView("data_temp_w")

    cons="select *,"+\
        ",".join(["(mx_streak_"+str(mop)+"m/view)*1 as rmx_streak_"+str(mop)+"m" for mop in range(8)[1:]])+\
        " from data_temp_w"
    df_=sqlContext.sql(cons)
    df_=write_aux(df_,path,"pre_rmax_streak",sqlContext)

    if include_num!=1:
        cols=["mx_streak_"+str(mop)+"m" for mop in range(8)[1:]]
        df_ = df_.drop(*cols)

    df_=write_aux(df_,path,"rmax_streak",sqlContext)
    priiint("Termina Racha de maximos consecutivos")
    return(df_)


#------------------------------------------------------------------
#--------------------------- Racha ponderada
@curry
def streak_weight_search(df,payment,dict_mp,sqlContext,path):
    df.createOrReplaceTempView("data_temp")
    def udf_streak_weight_search(payment,mop):
        if payment is None:
            return None
        elif len(payment)==0:
            return None
        else:
            pos=len(payment)
            m_=0
            for month in range(len(payment)):
                input_mop=val_value(payment[month],dict_mp)
                mul=(pos-month)*int(input_mop)
                m_+=mul #OK

            #consecutivos
            max_=0
            unos=0
            for m in range(len(payment)):
                input_mop=val_value(payment[m],dict_mp)
                if(input_mop==mop):
                    unos+=1
                    if(unos>max_):
                        max_=unos
                else:
                    unos=0

            #Creamos patron para encontrar el maxico
            inicio=re.search(str(mop)*max_,payment).start()

            num_=0
            for num in range(max_):
                num_+=len(payment)-inicio-num
            print(num_)
            print(m_)
            if m_!=0:
                rt_pd=float(num_)/float(m_)
                return(rt_pd)
            else:
                return None
    sqlContext.udf.register("udf_streak_weight_search", udf_streak_weight_search, StringType())

    cons="select *,"+\
        ",".join([" udf_streak_weight_search("+payment+","+str(mop)+")*1 as rchp_"+str(mop)+"m" for mop in range(8)[1:]])\
        +\
        " from data_temp"
    df_=sqlContext.sql(cons)

    df_=write_aux(df_,path,"streak_weight_search",sqlContext)
    priiint("Termina Racha ponderada")
    return(df_)

#------------------------------------------------------------------
#--------------------------- Maximo mop por periodo o full
@curry
def max_mop(df,payment,dict_mp,view,full,sqlContext,path,period=None):
    print("--------------------------- Maximo mop ")
    df.createOrReplaceTempView("data_temp")
    if period!=None:
        vws=[(str(period*(i-1)+1),str(period),str(period*i)) for i in range(24) if 0<period*i<=view]

    def udf_max_mop(payment):
        if payment is None:
            return None
        elif len(payment)==0:
            return None
        else:
            max_=-100
            for month in range(len(payment)):
                input_mop=val_value(payment[month],dict_mp)
                if(input_mop>max_):
                    max_=input_mop
            return max_

    sqlContext.udf.register("udf_max_mop", udf_max_mop, StringType())

    if full==1:
        df_=sqlContext.sql("select *, udf_max_mop("+payment+")*1 as max_mop_full, "+\
            ",".join(["udf_max_mop(substring("+payment+","+vws[i][0]+","+vws[i][1]+")) as max_mop_"+vws[i][2]+"m" for i
                in range(len(vws))])+\
            " from data_temp")
    else:
        df_=sqlContext.sql("select *,"+\
            ",".join(["udf_max_mop(substring("+payment+","+vws[i][0]+","+vws[i][1]+")) as max_mop_"+vws[i][2]+"m" for i
                in range(len(vws))])+\
            " from data_temp")

    df_=write_aux(df_,path,"max_mop",sqlContext)
    priiint("Termina maximo mop ")
    return(df_)

#------------------------------------------------------------------ Mes de ultima mora
# Regresa la posicion de la ultima mora de 2 a 7
@curry
def search_last_mop(df,payment,sqlContext,path):
    print("--------------------------- search_last_mop ")
    df.createOrReplaceTempView("data_temp")
    def udf_search_last_mop(payment,mop):
        if payment is None:
            return None
        elif len(payment)==0:
            return None
        else:
            if re.search(str(mop),payment)==None:
                rlast=0
            else:
                rlast=re.search(str(mop),payment).start()+1
        return(rlast)

    sqlContext.udf.register("udf_search_last_mop", udf_search_last_mop, StringType())

    cons="select *,"+\
        ",".join([" udf_search_last_mop("+payment+","+str(mop)+")*1 as last_"+str(mop)+"mop" for mop in range(8)[1:]])+\
        " from data_temp"
    df_=sqlContext.sql(cons)

    df_=write_aux(df_,path,"search_last_mop",sqlContext)
    priiint("Termina mes de ultima mora")
    return(df_)

#------------------------------------------------------------------ Flag total
# Bandera numero de mops iguales en toda en la vista
@curry
def flag_full(df,payment,mops,exclusions,sqlContext,path):
    if exclusions==1:
        df = df.withColumn(payment+"ex", regexp_replace(payment, 'Y', ''))
        df = df.withColumn(payment+"ex", regexp_replace(payment+"ex", 'X', ''))
        df = df.withColumn(payment+"ex", regexp_replace(payment+"ex", '0', ''))
        df = df.withColumn(payment+"ex", regexp_replace(payment+"ex", 'D', ''))
        df = df.withColumn(payment+"ex", regexp_replace(payment+"ex", 'U', ''))
    df.createOrReplaceTempView("data_temp")

    if mops=="":
        mops=[1,2,3,4,5,6,7]

    def udf_flag_full(payment,mop):
        if str(mop)*len(payment)==payment:
            return 1
        else:
            return 0
    sqlContext.udf.register("udf_flag_full", udf_flag_full, StringType())
    if exclusions==1:
        cons="select *,"+\
            ",".join([" udf_flag_full("+payment+"ex,"+str(mop)+")*1 as full_"+str(mop)+"mop" for mop in mops])+\
            " from data_temp"
    else:
        cons="select *,"+\
            ",".join([" udf_flag_full("+payment+","+str(mop)+")*1 as full_"+str(mop)+"mop" for mop in mops])+\
            " from data_temp"

    df_=sqlContext.sql(cons)
    if exclusions==1:
        df_=df_.drop(payment+"ex")

    df_=write_aux(df_,path,"flag_full",sqlContext)
    priiint("Termina flag full")
    return(df_)


#------------------------------------------------------------------ Posicion racha mas reciente
# Posicion ultima racha de n_buckets, con c casos.
@curry
def streak_first_search(df,payment,dict_mp,view,mops,consecutive,sqlContext,path):
    df.createOrReplaceTempView("data_temp")
    if mops=="":
        mops=[1,2,3,4,5,6,7]

    consecutives=[consecutive*i for i in range(view) if 0<consecutive*i<=view]
    combinations=[[str(mops[i]),str(consecutives[j])] for i in range(len(mops)) for j in range(len(consecutives)) ]

    def udf_streak_first_search(payment,mop,cons):
        flg_=0
        unos=0
        if payment is None:
            return None
        elif len(payment)==0:
            return None
        else:
            for month in range(len(payment)):
                input_mop=val_value(payment[month],dict_mp)
                if(input_mop==mop):
                    unos+=1
                    if unos>=cons:
                        flg_=1
                else:
                    unos=0
        if flg_==1:
            pos=re.search(str(mop)*cons,payment).start()+1
        else:
            pos=0
        return pos

    sqlContext.udf.register("udf_streak_first_search", udf_streak_first_search, StringType())

    df_=sqlContext.sql("select *,"+\
        ",".join(["udf_streak_first_search("+payment+","+",".join(combinations[i])+")*1 as rch_"+combinations[i][0]+"m_"
            +combinations[i][1]+"c" for i in range(len(combinations))])+\
        " from data_temp")

    df_=write_aux(df_,path,"streak_first_search",sqlContext)
    priiint("Posicion racha mas reciente")
    return(df_)

#------------------------------------------------------------------ Max_Min por Variable
@curry
def behavior(df,sqlContext,path):
    df.createOrReplaceTempView("df_temp_agrup")
    exclusions=['vintage','dt_rcnt_pymt_hist', 'id_ref', 'pymts_hist', 'align_payment', 'Category','fill_payment',
        'id_seq','full_vector']
    lista_vars=[item for item in (df.columns) if item not in exclusions]

    text="select vintage ,id_ref, Category, count(*) as otorgantes,"+",".join(["max("+var+") as max_"+var+", min("
        +var+") as min_"+var for var in lista_vars])+" from df_temp_agrup group by 1,2,3"
    query=sqlContext.sql(text)

    df_=write_aux(query,path,"behavior_intl",sqlContext)
    priiint("Otorgante, maximo - minimo")
    return(df_)

#------------------------------------------------------------------ Full Max Vector
@curry
def full_vector(df,payment,gap,dict_mp,view,sqlContext,path):

    # ------ Alineacion
    df_ali = align(df=df,payment=payment,gap=gap,view=view,sqlContext=sqlContext,path=path)
    df_ali_ = reduce(df=df_ali,payment="align_payment")
    df_ali_= write_aux(df_ali_,path,"align_payment",sqlContext)
    # ------ Missing Treatment
    df_fill = fill_reciente(df=df_ali_,payment="align_payment",sqlContext=sqlContext,path=path)
    print(df_ali.show())
    df_fill = df_fill.filter(payment+" is not null")
    df_fill = write_aux(df_fill,path,"fill_payment",sqlContext)
    df_fill.createOrReplaceTempView("data_split")
    print(df_fill.show())
    if view=="":
        aux_view=sqlContext.sql("select max(view) from data_split")
        aux_view=aux_view.collect()[0][0]
    else:
        aux_view=view
    print(f"La variable es {aux_view}")
    payment="fill_payment"
    # ------ Separa el vector en columnas auxiliares
    print("payment: "+str(payment)+"mob: "+str(aux_view))
    df_p0=sqlContext.sql("select *,"+",".join(["substring("+payment+","+str(mob+1)+",1) as mop_t"+str(mob) for mob
        in range(aux_view)])+" from data_split")
    df_p0 = write_aux(df_p0,path,"split",sqlContext)
    df_p0.createOrReplaceTempView("data_split_m")
    df_col=list(set(df_p0.columns)-set(["mop_t"+str(mob) for mob in range(aux_view)]))
    keys=dict_mp.keys()
    # ------ Compara casos especiales vs. diccionario
    df_p0=sqlContext.sql("select "+",".join(df_col)+","+
        ",".join(["case when "+" when ".join(["mop_t"+str(mob)+"=='"+let+"' then "+str(dict_mp[let]) for let in
            keys])+" else mop_t"+str(mob)+" end as mop_t"+str(mob) for mob in range(aux_view)])+" from data_split_m")
    df_p0 = write_aux(df_p0,path,"special_case",sqlContext)
    df_p0.createOrReplaceTempView("data_split_pre")
    df_pre=sqlContext.sql("select id_ref, vintage,"+",".join(["max(mop_t"+str(mob)+") as mop_t"+str(mob) for mob in
        range(aux_view)])+" from data_split_pre group by 1,2")
    df_pre.createOrReplaceTempView("data_split_fin")
    query_fin="select id_ref, vintage, concat("+",".join(["case when mop_t"+str(mob)+"='-1' then 'U' else mop_t"+str
        (mob)+" end" for mob in range(aux_view)])+") as full_vector from data_split_fin"
    df_fin=sqlContext.sql(query_fin)
    df_fin=df_fin.withColumn("Category",lit("Total"))
    df_fin = df_fin.withColumn("view",expr("length(full_vector)"))
    df_=write_aux(df_fin,path,"full_vector",sqlContext)
    priiint("full_vector")
    return(df_)

#------------------------------------------------------------------ Contador Caracteres por Vector

def count_payment(payment,letter):
    cont=0
    for month in range(len(payment)):
        if payment[month] == letter:
            cont += 1
    return(cont)


#------------------------------------------------------------------ Categorias
#@KV Ajuste de categoria
@curry
def category_intl(df):
    df=df.withColumn("Category",\
        when(col("id_con").isin(['CC','TE','SC']) & (col("typ_cr") == "R"),"tdc_rev")
        .when(col("id_con").isin(['CC','TE','SC']) & (col("typ_cr") == "O"),"tdc_sinlim")
        .when(col("id_con").isin(['CC','TE','SC']),"tdc")
        .when((col("id_con") == "PN"),"nomina")
        .when((col("id_con") == "PL"),"personal")
        .when(col("id_con").isin(['CL','LR']) & (col("nm_grntor") != "COMUNICACIONES"),"lineacred")
        #@Kv ajuste
        .when((col("id_con").isin(['AU','AL'])) | (col("nm_grntor").contains("AUTOMOTRIZ") & col("id_con").
            isin(['MI','LS','SE'])),"automovil")
        .when((col("id_con").isin(['RE','SM','HI'])) | (col("nm_grntor").contains("HIPOTECA") & col
            ("id_con").isin(['MI'])) | (col("nm_grntor").contains("BIENES RAICES") & col("id_con").isin(['LS'])),
            "bienes_raices")
        .when(col("id_con").isin(['CT','CS','HA','PA','PQ','RF','FI','RC','PR','DE','AG','RD','OA','RN','PG',
            'CE']),"PFAE")
        .when(col("nm_grntor").contains("SERVICIOS") & col("id_con").isin(['MI','PS']),"servicios")
        .when(col("nm_grntor").contains("COMUNICACIONES") & col("id_con").isin(['MI','CL']),"comunicaciones")
        .when(col("nm_grntor").contains("MICROFINANCIERA") & col("id_con").isin(['MI']),"micofinanciera")
        .when((col("id_con") == "AF"),"aparatos_muebles")
        .otherwise("sin_categoria"))
    cols=["id_con","nm_grntor","typ_cr"]
    df = df.drop(*cols)
    return(df)

#------------------------------------------------------------------ Pivote
@curry
def datapull_pivot_intl(df,exclusiones,sqlContext,path):
    lista_fin=[item for item in (df.columns) if item not in exclusiones]
    val_project(path+ "/temp_pivot")

    for i in lista_fin :
        df2 = df.withColumn("variable_", concat(col("Category"),lit("_"),lit(i)))
        df2 = df2.select("id_ref","vintage", i , "variable_")
        df2 = df2.withColumnRenamed(i, "value")
        df2 = df2.withColumn("value",df2["value"].cast(DoubleType()))
        df2.write.mode("overwrite").parquet(path+ "/temp_pivot/pivot_temporal_"+i)
    partial_files=[path+"/temp_pivot/pivot_temporal_"+ vt for vt in lista_fin]
    df_full=sqlContext.read.parquet(*partial_files)
    df_full.write.mode("overwrite").parquet(path+ "/temp_pivot/pivot_temporal_FULL")
    df = sqlContext.read.parquet(path+ "/temp_pivot/pivot_temporal_FULL")

    #Por id_ref y tipo de contrato se saca el maximo
    final = df.groupby("id_ref","vintage").pivot("variable_").avg("value")
    final.write.mode("overwrite").parquet(path+ "/Payment_Hist")
    #val_project(path+ "/temp_pivot")

#------------------------------------------------------------------ INTL Historic
@curry
def intl_hist(pivot,vintage_name,sqlContext,path):
    vintages=pivot.select(vintage_name).distinct()
    vintages=vintages.withColumn("mis",year(col(vintage_name))*100+month(col(vintage_name)))
    mis=vintages.select("mis").collect()
    mis = [int(mis[i][0]) for i in range(len(mis))]
    mis.sort()
    for m in mis:
        df_ini = sqlContext.sql("select * from gcgaacqmxpysp_work.intl_"+str(m))
        df_ini = pivot.join(df_ini,pivot.v_application_id==df_ini.id_ref,how="inner").drop(pivot.v_application_id)
        df_ini=df_ini.withColumn("mis_proc",(year(df_ini.mis_date)*100+month(df_ini.mis_date)))
        df_ini.write.parquet(path+"/time/aux_union/intl_"+str(m))

    partial_files=[path+"/time/aux_union/intl_"+str(m) for m in mis]
    df_full_final=sqlContext.read.parquet(*partial_files)
    df_full_final.write.parquet(path+"/intl_collect")
    df_full_final=sqlContext.read.parquet(path+"/intl_collect")
    #val_project(path+"/tmp")
    return(df_full_final)

#------------------------------------------------------------------ Auxiliares
def val_project(path):
    if evaluate_path(path)=="Exists":
        args_list=['hdfs', 'dfs', '-rm', '-f', '-r', '-skipTrash', path]
        proc=subprocess.Popen(args_list, stdout=subprocess.PIPE,stderr=subprocess.PIPE)
        proc.communicate()

def evaluate_path(path):
    args_list=['hdfs', 'dfs', '-test', '-d', path]
    proc = subprocess.Popen(args_list, stdout=subprocess.PIPE,
        stderr=subprocess.PIPE)
    proc.communicate()
    value=proc.returncode==0 and "Exists" or "No Exists"
    print(value, path)
    return value

def write_aux(df,path,name_tool,sqlContext):
    df.write.mode("overwrite").parquet(path+"/tools/"+name_tool)
    df = sqlContext.read.parquet(path+"/tools/"+name_tool)
    return(df)

def priiint(text):
    print
    ("--------------------------------------------------------------------------------")
    print
    ("--------------------------------------------------------------------------------")
    print
    ("--------------------------------------------------------------------------------")
    print
    ("--------------------------------------------------------------------------------")
    print
    ("--------------------------------------------------------------------------------")
    print
    ("--------------------------------------------------------------------------------")
    print
    ("--------------------------------------------------------------------------------")
    print
    ("--------------------------------------------------------------------------------")
    print("----------------------------- ",text," -----------------------------------------")
    print
    ("--------------------------------------------------------------------------------")
    print
    ("--------------------------------------------------------------------------------")
    print
    ("--------------------------------------------------------------------------------")
    print
    ("--------------------------------------------------------------------------------")
    print
    ("--------------------------------------------------------------------------------")
    print
    ("--------------------------------------------------------------------------------")
    print
    ("--------------------------------------------------------------------------------")
    print
    ("--------------------------------------------------------------------------------")

def df_truncate(df,columns,decimal=2):
    from pyspark.sql.functions import pow, lit,col
    from pyspark.sql.types import LongType
    m = pow(lit(10), decimal).cast(LongType())
    to_trunc=[el for el in columns if el in df.columns]
    no_match=[el for el in columns if el not in df.columns]
    print("No se encontraron",",".join([el for el in no_match]))
    for col_name in to_trunc:
        print(col_name)
        df=df.withColumn(col_name, (col(col_name) * m).cast(LongType()) / m)
    return(df)
