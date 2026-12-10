#---------------------------------------------------------------------------------
# K Vargas (KV32623)
# Fecha V2: 26 Agosto, 2023
# Tabla: INTL (buro)
# Agrupamiento, creacion de variables y missing treatment.
#---------------------------------------------------------------------------------
from pyspark import SparkContext, SparkConf
from pyspark.sql import HiveContext
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.functions import *
from cytoolz import curry
from cytoolz.functoolz import compose

@curry
def agg_intl1(intl):
    # typ_cr : I,M -> M
    # typ_cr : O,R -> Z
    intl=intl.withColumn("no_pymt_freq",when((col("no_pymt_freq").isNull()) & (col("typ_cr").isin("I","M")),"M").\
        otherwise(when((col("no_pymt_freq").isNull()) & (col("typ_cr").isin("O",
        "R")),"Z").otherwise(col("no_pymt_freq"))))

    intl_agg1 = intl.select("*").groupBy('id_ref','id_seq','vintage').agg(
        # CREDITOS REPORTADOS
        count("id_ref").alias("creditos_reportados"),
        # CREDITOS ABIERTOS
        sum(when((col("dt_canc").isNull()),1).otherwise(0)).alias("open_cred"),
        # CREDITOS CERRADOS
        sum(when((col("dt_canc").isNotNull()), 1).otherwise(0)).alias("closed_cred"),
        # CREDITOS BANAMEX
        sum(when((col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM')), 1).otherwise(0)).alias("bmx_creds"),
        # CREDITOS BANAMEX ABIERTOS
        sum(when((col("dt_canc").isNull()) & ((col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM'))), 1).otherwise(0)).alias("open_bmx_creds"),
        # @KV # CREDITOS BANAMEX POR TIPO DE CONTRATO
        sum(when(((col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM'))) & (col("id_con").isin(['CC','CL'])), 1).otherwise(0)).alias("bmx_creds_tdc"),
        sum(when(((col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM'))) & (col("id_con")=="PN"), 1).otherwise(0)).alias("bmx_creds_nomina"),
        sum(when(((col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM'))) & (col("id_con")=="PL"), 1).otherwise(0)).alias("bmx_creds_personal"),
        sum(when(((col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM'))) & (col("id_con")=="RE"), 1).otherwise(0)).alias("bmx_creds_bienes_raices"),
        sum(when(((col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM'))) & (col("id_con")=="AU"), 1).otherwise(0)).alias("bmx_creds_automovil"),
        sum(when(((col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM'))) & (col("id_con").isin(['PN','PL'])), 1).otherwise(0)).alias("bmx_creds_installment"),
        # @KV CREDITOS BANAMEX ABIERTOS
        sum(when((col("dt_canc").isNull()) & ((col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM'))) & (col("id_con").isin(['CC','CL'])), 1).otherwise(0)).alias("open_bmx_creds_tdc"),
        sum(when((col("dt_canc").isNull()) & ((col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM'))) & (col("id_con")=="PN"), 1).otherwise(0)).alias("open_bmx_creds_nomina"),
        sum(when((col("dt_canc").isNull()) & ((col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM'))) & (col("id_con")=="PL"), 1).otherwise(0)).alias("open_bmx_creds_personal"),
        sum(when((col("dt_canc").isNull()) & ((col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM'))) & (col("id_con")=="RE"), 1).otherwise(0)).alias("open_bmx_creds_bienes_raices"),
        sum(when((col("dt_canc").isNull()) & ((col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM'))) & (col("id_con")=="AU"), 1).otherwise(0)).alias("open_bmx_creds_automovil"),
        sum(when((col("dt_canc").isNull()) & ((col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM'))) & (col("id_con").isin(['PN','PL'])), 1).otherwise(0)).alias("open_bmx_creds_installment"),
        # @KV CREDITOS BANAMEX CERRADOS
        sum(when((col("dt_canc").isNotNull()) & ((col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM'))) & (col("id_con").isin(['CC','CL'])), 1).otherwise(0)).alias("closed_bmx_creds_tdc"),
        sum(when((col("dt_canc").isNotNull()) & ((col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM'))) & (col("id_con")=="PN"), 1).otherwise(0)).alias("closed_bmx_creds_nomina"),
        sum(when((col("dt_canc").isNotNull()) & ((col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM'))) & (col("id_con")=="PL"), 1).otherwise(0)).alias("closed_bmx_creds_personal"),
        sum(when((col("dt_canc").isNotNull()) & ((col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM'))) & (col("id_con")=="RE"), 1).otherwise(0)).alias("closed_bmx_creds_bienes_raices"),
        sum(when((col("dt_canc").isNotNull()) & ((col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM'))) & (col("id_con")=="AU"), 1).otherwise(0)).alias("closed_bmx_creds_automovil"),
        sum(when((col("dt_canc").isNotNull()) & ((col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM'))) & (col("id_con").isin(['PN','PL'])), 1).otherwise(0)).alias("closed_bmx_creds_installment"),
        # TIPO DE CONTRATO OVERALL
        sum(when(col("id_con").isin(['CC','TE','SC']) & (col("typ_cr") == "R"),1).otherwise(0)).alias("tdc_rev"),
        sum(when(col("id_con").isin(['CC','TE','SC']) & (col("typ_cr") == "O"),1).otherwise(0)).alias("tdc_sinlim"),
        sum(when(col("id_con").isin(['CC','TE','SC']),1).otherwise(0)).alias("tdc"),
        sum(when(col("id_con") == "PN",1).otherwise(0)).alias("nomina"),
        sum(when(col("id_con") == "PL",1).otherwise(0)).alias("personal"),
        sum(when(col("id_con").isin(['CL','LR']) & (col("nm_grntor") != "COMUNICACIONES"),1).otherwise(0)).alias("lineacred"),
        #@KV nueva definicin
        sum(when((col("id_con").isin(['AU','AL'])) | (col("nm_grntor").contains("AUTOMOTRIZ") & col("id_con").isin(['MI','LS','SE'])),1).otherwise(0)).alias("automovil"),
        sum(when(((col("id_con").isin(['RE','SM','HI'])) | (col("nm_grntor").contains("HIPOTECA") & col("id_con").isin(['MI'])) | (col("nm_grntor").contains("BIENES RAICES") & col("id_con").isin(['LS']))),1).otherwise(0)).alias("bienes_raices"),
        sum(when(col("id_con").isin(['CT','CS','HA','PA','PQ','RF','FI','RC','PR','DE','AG','RD','OA','RN','PG','CE']),1).otherwise(0)).alias("PFAE"),
        sum(when((col("nm_grntor") == "SERVICIOS") & (col("id_con").isin(['MI','PS'])),1).otherwise(0)).alias("servicios"),
        sum(when((col("nm_grntor") == "COMUNICACIONES") & (col("id_con").isin(['MI','CL'])),1).otherwise(0)).alias("comunicaciones"),
        sum(when((col("nm_grntor") == "MICROFINANCIERA") & (col("id_con").isin(['MI'])),1).otherwise(0)).alias("microfinanciera"),
        sum(when((col("id_con") == "AF"),1).otherwise(0)).alias("aparatos_muebles"),
        # CREDITOS ABIERTOS
        sum(when((col("dt_canc").isNull()) & col("id_con").isin(['CC','TE','SC']) & (col("typ_cr") == "R"),1).otherwise(0)).alias("open_tdc_rev"),
        sum(when((col("dt_canc").isNull()) & col("id_con").isin(['CC','TE','SC']) & (col("typ_cr") == "O"),1).otherwise(0)).alias("open_tdc_sinlim"),
        sum(when((col("dt_canc").isNull()) & col("id_con").isin(['CC','TE','SC']),1).otherwise(0)).alias("open_tdc"),
        sum(when((col("dt_canc").isNull()) & (col("id_con") == "PN"),1).otherwise(0)).alias("open_nomina"),
        sum(when((col("dt_canc").isNull()) & (col("id_con") == "PL"),1).otherwise(0)).alias("open_personal"),
        sum(when((col("dt_canc").isNull()) & col("id_con").isin(['CL','LR']) & (col("nm_grntor") != "COMUNICACIONES"),1).otherwise(0)).alias("open_lineacred"),
        #@KV - Ajuste de definicin
        sum(when((col("dt_canc").isNull()) & ((col("id_con").isin(['AU','AL'])) | (col("nm_grntor").contains("AUTOMOTRIZ") & col("id_con").isin(['MI','LS','SE']))),1).otherwise(0)).alias("open_automovil"),
        sum(when((col("dt_canc").isNull()) & (((col("id_con").isin(['RE','SM','HI'])) | (col("nm_grntor").contains("HIPOTECA") & col("id_con").isin(['MI'])) | (col("nm_grntor").contains("BIENES RAICES") & col("id_con").isin(['LS'])))),1).otherwise(0)).alias("open_bienes_raices"),
        sum(when((col("dt_canc").isNull()) & col("id_con").isin(['CT','CS','HA','PA','PQ','RF','FI','RC','PR','DE','AG','RD','OA','RN','PG','CE']),1).otherwise(0)).alias("open_PFAE"),
        sum(when((col("dt_canc").isNull()) & (col("nm_grntor").contains("SERVICIOS") & col("id_con").isin(['MI','PS'])),1).otherwise(0)).alias("open_servicios"),
        sum(when((col("dt_canc").isNull()) & (col("nm_grntor").contains("COMUNICACIONES") & col("id_con").isin(['MI','CL'])),1).otherwise(0)).alias("open_comunicaciones"),
        sum(when((col("dt_canc").isNull()) & (col("nm_grntor") == "MICROFINANCIERA") & (col("id_con").isin(['MI'])),1).otherwise(0)).alias("open_microfinanciera"),
        sum(when((col("dt_canc").isNull()) & (col("id_con") == "AF"),1).otherwise(0)).alias("open_aparatos_muebles"),
        # CREDITOS CERRADOS
        sum(when((col("dt_canc").isNotNull()) & col("id_con").isin(['CC','TE','SC']) & (col("typ_cr") == "R"),1).otherwise(0)).alias("closed_tdc_rev"),
        sum(when((col("dt_canc").isNotNull()) & col("id_con").isin(['CC','TE','SC']) & (col("typ_cr") == "O"),1).otherwise(0)).alias("closed_tdc_sinlim"),
        sum(when((col("dt_canc").isNotNull()) & col("id_con").isin(['CC','TE','SC']),1).otherwise(0)).alias("closed_tdc"),
        sum(when((col("dt_canc").isNotNull()) & (col("id_con") == "PN"),1).otherwise(0)).alias("closed_nomina"),
        sum(when((col("dt_canc").isNotNull()) & (col("id_con") == "PL"),1).otherwise(0)).alias("closed_personal"),
        sum(when((col("dt_canc").isNotNull()) & col("id_con").isin(['CL','LR']) & (col("nm_grntor") != "COMUNICACIONES"),1).otherwise(0)).alias("closed_lineacred"),
        #@KV - Ajuste de definición
        sum(when((col("dt_canc").isNotNull()) & ((col("id_con").isin(['AU','AL'])) | (col("nm_grntor").contains("AUTOMOTRIZ") & col("id_con").isin(['MI','LS','SE']))),1).otherwise(0)).alias("closed_automovil"),
        sum(when((col("dt_canc").isNotNull()) & (((col("id_con").isin(['RE','SM','HI'])) | (col("nm_grntor").contains("HIPOTECA") & col("id_con").isin(['MI'])) | (col("nm_grntor").contains("BIENES RAICES") & col("id_con").isin(['LS'])))),1).otherwise(0)).alias("closed_bienes_raices"),
        sum(when((col("dt_canc").isNotNull()) & col("id_con").isin(['CT','CS','HA','PA','PQ','RF','FI','RC','PR','DE','AG','RD','OA','RN','PG','CE']),1).otherwise(0)).alias("closed_PFAE"),
        sum(when((col("dt_canc").isNotNull()) & (col("nm_grntor").contains("SERVICIOS") & col("id_con").isin(['MI','PS'])),1).otherwise(0)).alias("closed_servicios"),
        sum(when((col("dt_canc").isNotNull()) & (col("nm_grntor").contains("COMUNICACIONES") & col("id_con").isin(['MI','CL'])),1).otherwise(0)).alias("closed_comunicaciones"),
        sum(when((col("dt_canc").isNotNull()) & (col("nm_grntor") == "MICROFINANCIERA") & (col("id_con").isin(['MI'])),1).otherwise(0)).alias("closed_microfinanciera"),
        sum(when((col("dt_canc").isNotNull()) & (col("id_con") == "AF"),1).otherwise(0)).alias("closed_aparatos_muebles"),
        # MESES DESDE LA APERTURA MAS RECIENTE Y MAS ANTIGUA DE CREDITOS ABIERTOS
        # TDC
        round((-1)*months_between(trunc(max(when(col('ID_CON').isin(['CC','TE','SC']) & col("dt_open").isNotNull() & col('dt_canc').isNull(), col('DT_OPEN')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('newest_tdc'),
        round((-1)*months_between(trunc(min(when(col('ID_CON').isin(['CC','TE','SC']) & col("dt_open").isNotNull() & col('dt_canc').isNull(), col('DT_OPEN')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('oldest_tdc'),
        # NOMINA
        round((-1)*months_between(trunc(max(when((col('ID_CON') == 'PN') & col("dt_open").isNotNull() & col('dt_canc').isNull(), col('DT_OPEN')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('newest_nom'),
        round((-1)*months_between(trunc(min(when((col('ID_CON') == 'PN') & col("dt_open").isNotNull() & col('dt_canc').isNull(), col('DT_OPEN')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('oldest_nom'),
        # PERSONAL
        round((-1)*months_between(trunc(max(when((col('ID_CON') == 'PL') & col("dt_open").isNotNull() & col('dt_canc').isNull(), col('DT_OPEN')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('newest_cp'),
        round((-1)*months_between(trunc(min(when((col('ID_CON') == 'PL') & col("dt_open").isNotNull() & col('dt_canc').isNull(), col('DT_OPEN')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('oldest_cp'),
        # LINEA CREDITO
        round((-1)*months_between(trunc(max(when(col('ID_CON').isin(['RE','SM','HI']) & col("dt_open").isNotNull() & col('dt_canc').isNull(), col('DT_OPEN')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('newest_lc'),
        round((-1)*months_between(trunc(min(when(col('ID_CON').isin(['RE','SM','HI']) & col("dt_open").isNotNull() & col('dt_canc').isNull(), col('DT_OPEN')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('oldest_lc'),

        #@KV - Ajuste de definición
        # AUTO
        round((-1)*months_between(trunc(max(when(((col("id_con").isin(['AU','AL'])) | (col("nm_grntor").contains("AUTOMOTRIZ") & col("id_con").isin(['MI','LS','SE']))) & col("dt_open").isNotNull() & col('dt_canc').isNull(), col('DT_OPEN')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('newest_au'),
        round((-1)*months_between(trunc(min(when(((col("id_con").isin(['AU','AL'])) | (col("nm_grntor").contains("AUTOMOTRIZ") & col("id_con").isin(['MI','LS','SE']))) & col("dt_open").isNotNull() & col('dt_canc').isNull(), col('DT_OPEN')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('oldest_au'),
        # B RAIZ
        round((-1)*months_between(trunc(max(when((((col("id_con").isin(['RE','SM','HI'])) | (col("nm_grntor").contains("HIPOTECA") & col("id_con").isin(['MI'])) | (col("nm_grntor").contains("BIENES RAICES") & col("id_con").isin(['LS']))) & col("dt_open").isNotNull() & col('dt_canc').isNull()), col('DT_OPEN')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('newest_mortg'),
        round((-1)*months_between(trunc(min(when((((col("id_con").isin(['RE','SM','HI'])) | (col("nm_grntor").contains("HIPOTECA") & col("id_con").isin(['MI'])) | (col("nm_grntor").contains("BIENES RAICES") & col("id_con").isin(['LS']))) & col('dt_canc').isNull()), col('DT_OPEN')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('oldest_mortg'),
        # PFAE
        round((-1)*months_between(trunc(max(when((col("id_con").isin(['CT','CS','HA','PA','PQ','RF','FI','RC','PR','DE','AG','RD','OA','RN','PG','CE'])) & col("dt_open").isNotNull() & col('dt_canc').isNull(), col('DT_OPEN')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('newest_pfae'),
        round((-1)*months_between(trunc(min(when((col("id_con").isin(['CT','CS','HA','PA','PQ','RF','FI','RC','PR','DE','AG','RD','OA','RN','PG','CE'])) & col("dt_open").isNotNull() & col('dt_canc').isNull(), col('DT_OPEN')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('oldest_pfae'),
        # SERVICIOS
        round((-1)*months_between(trunc(max(when((col("nm_grntor").contains("SERVICIOS") & col("id_con").isin(['MI','PS'])) & col("dt_open").isNotNull() & col('dt_canc').isNull(), col('DT_OPEN')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('newest_serv'),
        round((-1)*months_between(trunc(min(when((col("nm_grntor").contains("SERVICIOS") & col("id_con").isin(['MI','PS'])) & col("dt_open").isNotNull() & col('dt_canc').isNull(), col('DT_OPEN')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('oldest_serv'),
        # COMUNICACIONES
        round((-1)*months_between(trunc(max(when((col("nm_grntor").contains("COMUNICACIONES") & col("id_con").isin(['MI','CL'])) & col("dt_open").isNotNull() & col('dt_canc').isNull(), col('DT_OPEN')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('newest_com'),
        round((-1)*months_between(trunc(min(when((col("nm_grntor").contains("COMUNICACIONES") & col("id_con").isin(['MI','CL'])) & col("dt_open").isNotNull() & col('dt_canc').isNull(), col('DT_OPEN')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('oldest_com'),
        # MICROF
        round((-1)*months_between(trunc(max(when((col("nm_grntor") == "MICROFINANCIERA") & (col("id_con").isin(['MI'])) & (col("dt_open").isNotNull()) & (col('dt_canc').isNull()), col('DT_OPEN')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('newest_mf'),
        round((-1)*months_between(trunc(min(when((col("nm_grntor") == "MICROFINANCIERA") & (col("id_con").isin(['MI'])) & (col("dt_open").isNotNull()) & (col('dt_canc').isNull()), col('DT_OPEN')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('oldest_mf'),
        # Aparatos/muebles
        round((-1)*months_between(trunc(max(when((col("id_con") == "AF") & (col("dt_open").isNotNull()) & (col('dt_canc').isNull()), col('DT_OPEN')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('newest_apar'),
        round((-1)*months_between(trunc(min(when((col("id_con") == "AF") & col("dt_open").isNotNull() & (col('dt_canc').isNull()), col('DT_OPEN')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('oldest_apar'),
        # Overall
        round((-1)*months_between(trunc(max(when(col("dt_open").isNotNull() & col('dt_canc').isNull(),col('DT_OPEN')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')),'month'))).alias('newest_cliente'),
        round((-1)*months_between(trunc(min(when(col("dt_open").isNotNull() & col('dt_canc').isNull(),col('DT_OPEN')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')),'month'))).alias('oldest_cliente'),

        round((-1)*months_between(trunc(max(when(col("dt_open").isNotNull() & col('dt_canc').isNull() & (col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM')),col('DT_OPEN')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('newest_cliente_banamex'),
        round((-1)*months_between(trunc(min(when(col("dt_open").isNotNull() & col('dt_canc').isNull() & (col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM')), col('DT_OPEN')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('oldest_cliente_banamex'),
        round((-1)*months_between(trunc(max(when(col("dt_open").isNotNull() & col('dt_canc').isNull() & (~col("nm_grntor").contains('BANAMEX') | ~col("nm_grntor").contains('SOFOM')), col('DT_OPEN')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('newest_cliente_no_banamex'),
        round((-1)*months_between(trunc(min(when(col("dt_open").isNotNull() & col('dt_canc').isNull() & (~col("nm_grntor").contains('BANAMEX') | ~col("nm_grntor").contains('SOFOM')), col('DT_OPEN')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('oldest_cliente_no_banamex'),
        #FECHAS HISTORICAS - MESES ENTRE EL PAGO HISTORICO MAS RECIENTE VS MAS ANTIGUO
        # Overall
        round((-1)*months_between(trunc(max(when(col('DT_OLDEST_PYMT_HIST').isNotNull(), col('DT_OLDEST_PYMT_HIST')).otherwise(lit(None))), 'month'), trunc(max(when(col('DT_RCNT_PYMT_HIST').isNotNull(), col('DT_RCNT_PYMT_HIST')).otherwise(lit(None))), 'month'))).alias('mob_payhist_cliente'),
        round((-1)*months_between(trunc(max(when(col('DT_OLDEST_PYMT_HIST').isNotNull() & ((col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM'))), col('DT_OLDEST_PYMT_HIST')).otherwise(lit(None))), 'month'), trunc(max(when(col('DT_RCNT_PYMT_HIST').isNotNull() & ((col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM'))), col('DT_RCNT_PYMT_HIST')).otherwise(lit(None))), 'month'))).alias('mob_payhist_cliente_banamex'),
        round((-1)*months_between(trunc(max(when(col('DT_OLDEST_PYMT_HIST').isNotNull() & ((~col("nm_grntor").contains('BANAMEX') | ~col("nm_grntor").contains('SOFOM'))), col('DT_OLDEST_PYMT_HIST')).otherwise(lit(None))), 'month'), trunc(max(when(col('DT_RCNT_PYMT_HIST').isNotNull() & ((~col("nm_grntor").contains('BANAMEX') | ~col("nm_grntor").contains('SOFOM'))), col('DT_RCNT_PYMT_HIST')).otherwise(lit(None))), 'month'))).alias('mob_payhist_cliente_no_banamex'),
        round((-1)*months_between(trunc(max(when(col('DT_RCNT_PYMT_HIST').isNotNull(), col('DT_RCNT_PYMT_HIST')).otherwise(lit(None))), 'month'), trunc(max(when(col('DT_LST_PYMT').isNotNull(), col('DT_LST_PYMT')).otherwise(lit(None))), 'month'))).alias('mob_last_payhist_cliente'),
        round((-1)*months_between(trunc(max(when(col('DT_RCNT_PYMT_HIST').isNotNull() & ((col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM'))), col('DT_RCNT_PYMT_HIST')).otherwise(lit(None))), 'month'), trunc(max(when(col('DT_LST_PYMT').isNotNull() & ((col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM'))), col('DT_LST_PYMT')).otherwise(lit(None))), 'month'))).alias('mob_last_payhist_cliente_banamex'),
        round((-1)*months_between(trunc(max(when(col('DT_RCNT_PYMT_HIST').isNotNull() & ((~col("nm_grntor").contains('BANAMEX') | ~col("nm_grntor").contains('SOFOM'))), col('DT_RCNT_PYMT_HIST')).otherwise(lit(None))), 'month'), trunc(max(when(col('DT_LST_PYMT').isNotNull() & ((~col("nm_grntor").contains('BANAMEX') | ~col("nm_grntor").contains('SOFOM'))), col('DT_LST_PYMT')).otherwise(lit(None))), 'month'))).alias('mob_last_payhist_cliente_no_banamex'),
        # SALDO VIGENTE
        sum(when((col("typ_cr") == 'R') & col('id_con').isin(['CC','TE','SC']), col('AMT_CURR_REMN')).otherwise(0)).alias('sdo_vig_tdc_rev'),
        sum(when((col("typ_cr") == 'O') & col('id_con').isin(['CC','TE','SC']), col('AMT_CURR_REMN')).otherwise(0)).alias('sdo_vig_tdc_sinlim'),
        sum(when(col("id_con").isin(['CC','TE','SC']), col('AMT_CURR_REMN')).otherwise(0)).alias('sdo_vig_tdc'),
        sum(when(col("id_con") == 'PN', col('AMT_CURR_REMN')).otherwise(0)).alias('sdo_vig_nomina'),
        sum(when(col("id_con") == 'PL', col('AMT_CURR_REMN')).otherwise(0)).alias('sdo_vig_personal'),
        sum(when(col("id_con").isin(['CL','LR']) & (col('nm_grntor') != 'COMUNICACIONES'), col('AMT_CURR_REMN')).otherwise(0)).alias('sdo_vig_lineacred'),
        #@KV Ajuste definición
        sum(when(((col("id_con").isin(['AU','AL'])) | (col("nm_grntor").contains("AUTOMOTRIZ")) & col("id_con").isin(['MI','LS','SE'])), col('AMT_CURR_REMN')).otherwise(0)).alias('sdo_vig_automovil'),
        sum(when((((col("id_con").isin(['RE','SM','HI'])) | (col("nm_grntor").contains("HIPOTECA") & col("id_con").isin(['MI'])) | (col("nm_grntor").contains("BIENES RAICES") & col("id_con").isin(['LS'])))), col('AMT_CURR_REMN')).otherwise(0)).alias('sdo_vig_bienes_raices'),
        sum(when((col("id_con").isin(['CT','CS','HA','PA','PQ','RF','FI','RC','PR','DE','AG','RD','OA','RN','PG','CE'])), col('AMT_CURR_REMN')).otherwise(0)).alias('sdo_vig_pfae'),
        sum(when((col("nm_grntor").contains("SERVICIOS") & col("id_con").isin(['MI','PS'])), col('AMT_CURR_REMN')).otherwise(0)).alias('sdo_vig_servicios'),
        sum(when((col("nm_grntor").contains("COMUNICACIONES") & col("id_con").isin(['MI','CL'])), col('AMT_CURR_REMN')).otherwise(0)).alias('sdo_vig_comunicaciones'),
        sum(when((col("nm_grntor") == "MICROFINANCIERA") & (col("id_con").isin(['MI'])), col('AMT_CURR_REMN')).otherwise(0)).alias('sdo_vig_microfinanciera'),
        sum(when((col("id_con") == "AF"), col('AMT_CURR_REMN')).otherwise(0)).alias('sdo_vig_aparatos_muebles'),
        sum(col("AMT_CURR_REMN")).alias("sdo_vig_cliente"),
        sum(when((col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM')),col('AMT_CURR_REMN')).otherwise(0)).alias('sdo_vig_cliente_banamex'),
        sum(when((~col("nm_grntor").contains('BANAMEX') | ~col("nm_grntor").contains('SOFOM')),col('AMT_CURR_REMN')).otherwise(0)).alias('sdo_vig_cliente_no_banamex'),

        # SALDO VENCIDO -
        sum(when((col("typ_cr") == 'R') & col('id_con').isin(['CC','TE','SC']), col('AMT_OUT_DT_REMN')).otherwise(0)).alias('sdo_venc_tdc_rev'),
        sum(when((col("typ_cr") == 'O') & col('id_con').isin(['CC','TE','SC']), col('AMT_OUT_DT_REMN')).otherwise(0)).alias('sdo_venc_tdc_sinlim'),
        sum(when(col("id_con").isin(['CC','TE','SC']), col('AMT_OUT_DT_REMN')).otherwise(0)).alias('sdo_venc_tdc'),
        sum(when(col("id_con") == 'PN', col('AMT_OUT_DT_REMN')).otherwise(0)).alias('sdo_venc_nomina'),
        sum(when(col("id_con") == 'PL', col('AMT_OUT_DT_REMN')).otherwise(0)).alias('sdo_venc_personal'),
        sum(when(col("id_con").isin(['CL','LR']) & (col('nm_grntor') != 'COMUNICACIONES'), col('AMT_OUT_DT_REMN')).otherwise(0)).alias('sdo_venc_lineacred'),
        # @KV Ajuste de definiciones
        sum(when(((col("id_con").isin(['AU','AL'])) | (col("nm_grntor").contains("AUTOMOTRIZ")) & col("id_con").isin(['MI','LS','SE'])), col('AMT_OUT_DT_REMN')).otherwise(0)).alias('sdo_venc_automovil'),
        sum(when((((col("id_con").isin(['RE','SM','HI'])) | (col("nm_grntor").contains("HIPOTECA") & col("id_con").isin(['MI'])) | (col("nm_grntor").contains("BIENES RAICES") & col("id_con").isin(['LS'])))), col('AMT_OUT_DT_REMN')).otherwise(0)).alias('sdo_venc_bienes_raices'),
        sum(when((col("id_con").isin(['CT','CS','HA','PA','PQ','RF','FI','RC','PR','DE','AG','RD','OA','RN','PG','CE'])), col('AMT_OUT_DT_REMN')).otherwise(0)).alias('sdo_venc_pfae'),
        sum(when((col("nm_grntor").contains("SERVICIOS") & col("id_con").isin(['MI','PS'])), col('AMT_OUT_DT_REMN')).otherwise(0)).alias('sdo_venc_servicios'),
        sum(when((col("nm_grntor").contains("COMUNICACIONES") & col("id_con").isin(['MI','CL'])), col('AMT_OUT_DT_REMN')).otherwise(0)).alias('sdo_venc_comunicaciones'),
        sum(when((col("nm_grntor") == "MICROFINANCIERA") & (col("id_con").isin(['MI'])), col('AMT_OUT_DT_REMN')).otherwise(0)).alias('sdo_venc_microfinanciera'),
        sum(when((col("id_con") == "AF"), col('AMT_OUT_DT_REMN')).otherwise(0)).alias('sdo_venc_aparatos_muebles'),
        sum(col("AMT_OUT_DT_REMN")).alias("sdo_venc_cliente"),
        sum(when((col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM')),col('AMT_OUT_DT_REMN')).otherwise(0)).alias('sdo_venc_cliente_banamex'),
        sum(when((~col("nm_grntor").contains('BANAMEX') | ~col("nm_grntor").contains('SOFOM')),col('AMT_OUT_DT_REMN')).otherwise(0)).alias('sdo_venc_cliente_no_banamex'),
        # LIMITE DE CREDITO
        max(when((col('typ_cr') == 'R') & col('id_con').isin(['CC','TE','SC']), col('AMT_CR_LMT')).otherwise(0)).alias('maxlim_tdc_rev'),      # LIMITE DE CREDITO
        max(when((col('typ_cr') == 'O') & col('id_con').isin(['CC','TE','SC']), col('amt_max_cr')).otherwise(0)).alias('maxlim_tdc_sinlim'),    # MAXIMO SALDO
        max(when((col('typ_cr') == 'R') & col('id_con').isin(['CC','TE','SC']), col('AMT_CR_LMT')).otherwise(when((col('typ_cr') == 'O') & col('id_con').isin(['CC','TE','SC']), col('amt_max_cr')))).alias('maxlim_tdc'), # MAX ENTRE LIMITE CREDITO Y MAXIMO SALDO
        max(when((col('id_con') == 'PN'), col('amt_max_cr')).otherwise(0)).alias('maxlim_nomina'),
        max(when((col('id_con') == 'PL'), col('amt_max_cr')).otherwise(0)).alias('maxlim_personal'),
        max(when((col("id_con").isin(['CL'])) & (col("nm_grntor") != 'COMUNICACIONES'),col('amt_max_cr')).otherwise(0)).alias('maxlim_lineacred'),
        #@KV Ajuste definicin
        max(when((col("id_con").isin(['AU','AL'])) | (col("nm_grntor").contains("AUTOMOTRIZ") & col("id_con").isin(['MI','LS','SE'])), col('amt_max_cr')).otherwise(0)).alias('maxlim_automovil'),
        max(when((((col("id_con").isin(['RE','SM','HI'])) | (col("nm_grntor").contains("HIPOTECA") & col("id_con").isin(['MI'])) | (col("nm_grntor").contains("BIENES RAICES") & col("id_con").isin(['LS'])))), col('amt_max_cr')).otherwise(0)).alias('maxlim_bienes_raices'),
        max(when(col("id_con").isin(['CT','CS','HA','PA','PQ','RF','FI','RC','PR','DE','AG','RD','OA','RN','PG','CE']), col('amt_max_cr')).otherwise(0)).alias('maxlim_pfae'),
        max(when((col("nm_grntor").contains("SERVICIOS")) & (col("id_con").isin(['MI','PS'])), col('amt_max_cr')).otherwise(0)).alias('maxlim_servicios'),
        max(when((col("nm_grntor").contains("COMUNICACIONES")) & (col("id_con").isin(['MI','CL'])), col('amt_max_cr')).otherwise(0)).alias('maxlim_comunicaciones'),
        max(when((col("nm_grntor") == "MICROFINANCIERA") & (col("id_con").isin(['MI'])),col('amt_max_cr')).otherwise(0)).alias('maxlim_microfinanciera'),
        max(when((col('id_con') == 'AF'), col('amt_max_cr')).otherwise(0)).alias('maxlim_aparatos_muebles'),
        sum(col("AMT_CR_LMT")).alias("maxlim_cliente"),
        sum(col("amt_max_cr")).alias("maxsdo_cliente"),
        sum(when(col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM'),col('AMT_CR_LMT')).otherwise(0)).alias('maxlim_cliente_banamex'),
        sum(when(~col("nm_grntor").contains('BANAMEX') | ~col("nm_grntor").contains('SOFOM'),col('AMT_CR_LMT')).otherwise(0)).alias('maxlim_cliente_no_banamex'),
        sum(when(col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM'),col('amt_max_cr')).otherwise(0)).alias('maxsdo_cliente_banamex'),
        sum(when(~col("nm_grntor").contains('BANAMEX') | ~col("nm_grntor").contains('SOFOM'),col('amt_max_cr')).otherwise(0)).alias('maxsdo_cliente_no_banamex'),
        # TIPO DE PAGO
        sum(when(col('dt_canc').isNull() & (col('no_pymt_freq') == 'B'), 1).otherwise(0)).alias('cred_bimestral'),
        sum(when(col('dt_canc').isNull() & (col('no_pymt_freq') == 'D'), 1).otherwise(0)).alias('cred_diario'),
        sum(when(col('dt_canc').isNull() & (col('no_pymt_freq') == 'H'), 1).otherwise(0)).alias('cred_semestral'),
        sum(when(col('dt_canc').isNull() & (col('no_pymt_freq') == 'K'), 1).otherwise(0)).alias('cred_catorcenal'),
        sum(when(col('dt_canc').isNull() & (col('no_pymt_freq') == 'M'), 1).otherwise(0)).alias('cred_mensual'),
        sum(when(col('dt_canc').isNull() & (col('no_pymt_freq') == 'P'), 1).otherwise(0)).alias('cred_deduccion'),
        sum(when(col('dt_canc').isNull() & (col('no_pymt_freq') == 'Q'), 1).otherwise(0)).alias('cred_trimestral'),
        sum(when(col('dt_canc').isNull() & (col('no_pymt_freq') == 'S'), 1).otherwise(0)).alias('cred_quincenal'),
        sum(when(col('dt_canc').isNull() & (col('no_pymt_freq') == 'V'), 1).otherwise(0)).alias('cred_variable'),
        sum(when(col('dt_canc').isNull() & (col('no_pymt_freq') == 'W'), 1).otherwise(0)).alias('cred_semanal'),
        sum(when(col('dt_canc').isNull() & (col('no_pymt_freq') == 'Y'), 1).otherwise(0)).alias('cred_anual'),
        sum(when(col('dt_canc').isNull() & (col('no_pymt_freq') == 'Z'), 1).otherwise(0)).alias('cred_pagmin'),
        # AMOUNT TIPO DE PAGO
        sum(when(col('dt_canc').isNull() & (col('no_pymt_freq') == 'B'), col('amt_pymt')).otherwise(0)).alias('pago_bimestral'),
        sum(when(col('dt_canc').isNull() & (col('no_pymt_freq') == 'D'), col('amt_pymt')).otherwise(0)).alias('pago_diario'),
        sum(when(col('dt_canc').isNull() & (col('no_pymt_freq') == 'H'), col('amt_pymt')).otherwise(0)).alias('pago_semestral'),
        sum(when(col('dt_canc').isNull() & (col('no_pymt_freq') == 'K'), col('amt_pymt')).otherwise(0)).alias('pago_catorcenal'),
        sum(when(col('dt_canc').isNull() & (col('no_pymt_freq') == 'M'), col('amt_pymt')).otherwise(0)).alias('pago_mensual'),
        sum(when(col('dt_canc').isNull() & (col('no_pymt_freq') == 'P'), col('amt_pymt')).otherwise(0)).alias('pago_deduccion'),
        sum(when(col('dt_canc').isNull() & (col('no_pymt_freq') == 'Q'), col('amt_pymt')).otherwise(0)).alias('pago_trimestral'),
        sum(when(col('dt_canc').isNull() & (col('no_pymt_freq') == 'S'), col('amt_pymt')).otherwise(0)).alias('pago_quincenal'),
        sum(when(col('dt_canc').isNull() & (col('no_pymt_freq') == 'V'), col('amt_pymt')).otherwise(0)).alias('pago_variable'),
        sum(when(col('dt_canc').isNull() & (col('no_pymt_freq') == 'W'), col('amt_pymt')).otherwise(0)).alias('pago_semanal'),
        sum(when(col('dt_canc').isNull() & (col('no_pymt_freq') == 'Y'), col('amt_pymt')).otherwise(0)).alias('pago_anual'),
        sum(when(col('dt_canc').isNull() & (col('no_pymt_freq') == 'Z'), col('amt_pymt')).otherwise(0)).alias('pago_pagmin'),
        # PAGO MENSUAL DEL CLIENTE DE CREDITOS ABIERTOS
        sum(when(col('dt_canc').isNull(), col('amt_pymt')).otherwise(0)).alias('pago_cliente'),
        #@KV
        sum(when(col('dt_canc').isNull() & (col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM')), col('amt_pymt')).otherwise(0)).alias('pago_cliente_banamex'),
        sum(when(col('dt_canc').isNull() & (~col("nm_grntor").contains('BANAMEX') | ~col("nm_grntor").contains('SOFOM')), col('amt_pymt')).otherwise(0)).alias('pago_cliente_no_banamex'),
        # PAGO POR PRODUCTO
        sum(when(col('id_con').isin(['CC','TE','SC']), col('amt_pymt')).otherwise(0)).alias('pymt_tdc'),
        sum(when(col('id_con').isin(['CL','LR']) & (col('nm_grntor') != 'COMUNICACIONES'), col('amt_pymt')).otherwise(0)).alias('pymt_lineacred'),
        sum(when((col('id_con') == 'PN'), col('amt_pymt')).otherwise(0)).alias('pymt_nomina'),
        sum(when((col('id_con') == 'PL'), col('amt_pymt')).otherwise(0)).alias('pymt_personal'),
        #@KV - Ajuste en definiciones
        sum(when((col("id_con").isin(['AU','AL'])) | (col("nm_grntor").contains("AUTOMOTRIZ") & col("id_con").isin(['MI','LS','SE'])), col('amt_pymt')).otherwise(0)).alias('pymt_automovil'),
        sum(when((((col("id_con").isin(['RE','SM','HI'])) | (col("nm_grntor").contains("HIPOTECA") & col("id_con").isin(['MI'])) | (col("nm_grntor").contains("BIENES RAICES") & col("id_con").isin(['LS'])))), col('amt_pymt')).otherwise(0)).alias('pymt_bienes_raices'),
        sum(when((col("id_con").isin(['CT','CS','HA','PA','PQ','RF','FI','RC','PR','DE','AG','RD','OA','RN','PG','CE'])), col('amt_pymt')).otherwise(0)).alias('pymt_pfae'),
        sum(when((col("nm_grntor").contains("SERVICIOS")) & (col("id_con").isin(['MI','PS'])), col('amt_pymt')).otherwise(0)).alias('pymt_servicios'),
        sum(when((col("nm_grntor").contains("COMUNICACIONES")) & (col("id_con").isin(['MI','CL'])), col('amt_pymt')).otherwise(0)).alias('pymt_comunicaciones'),
        sum(when((col("nm_grntor") == "MICROFINANCIERA") & (col("id_con").isin(['MI'])), col('amt_pymt')).otherwise(0)).alias('pymt_microfinanciera'),
        sum(when((col('id_con') == 'AF'), col('amt_pymt')).otherwise(0)).alias('pymt_muebles_aparatos'),
        # MESES DESDE PRIMER CREDITO REPORTADO EN BURO
        ((-1)*round(months_between(trunc(min(col('dt_open')), 'month'), trunc(first(col('vintage')), 'month')))/12).alias("antq_firstcred_y"),
        ((-1)*round(months_between(trunc(min(col('dt_open')), 'month'), trunc(first(col('vintage')), 'month')))).alias("antq_firstcred_m"),
        ((-1)*round(months_between(trunc(min(when(col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM'),col('dt_open')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month')))/12).alias("antq_firstcred_y_banamex"),
        ((-1)*round(months_between(trunc(min(when(col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM'),col('dt_open')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month')))).alias("antq_firstcred_m_banamex"),
        ((-1)*round(months_between(trunc(min(when(~col("nm_grntor").contains('BANAMEX') | ~col("nm_grntor").contains('SOFOM'),col('dt_open')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month')))/12).alias("antq_firstcred_y_no_banamex"),
        ((-1)*round(months_between(trunc(min(when(~col("nm_grntor").contains('BANAMEX') | ~col("nm_grntor").contains('SOFOM'),col('dt_open')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month')))).alias("antq_firstcred_m_no_banamex"),
        # FECHA ULTIMA COMPRA O DISPOSICION
        round(((-1)*months_between(trunc(max(when(col('DT_CANC').isNull() & (col('TYP_CR') == 'R') & col("id_con").isin(['CC','TE','SC'])), col('DT_LST_BUY')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_lastpurch_tdc_rev'),
        round(((-1)*months_between(trunc(max(when(col('DT_CANC').isNull() & (col('TYP_CR') == 'O') & col("id_con").isin(['CC','TE','SC'])), col('DT_LST_BUY')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_lastpurch_tdc_sinlim'),
        round(((-1)*months_between(trunc(max(when(col('DT_CANC').isNull() & col("ID_CON").isin(['CC','TE','SC'])), col('DT_LST_BUY')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_lastpurch_tdc'),
        round(((-1)*months_between(trunc(max(when(col('DT_CANC').isNull() & (col("ID_CON") == 'PN')), col('DT_LST_BUY')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_lastpurch_nomina'),
        round(((-1)*months_between(trunc(max(when(col('DT_CANC').isNull() & (col("ID_CON") == 'PL')), col('DT_LST_BUY')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_lastpurch_pers'),
        round(((-1)*months_between(trunc(max(when(col('DT_CANC').isNull() & col("ID_CON").isin(['CL','LR']) & (col("nm_grntor") != 'COMUNICACIONES')), col('DT_LST_BUY')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_lastpurch_linecred'),
        #@KV - Ajuste en definiciones
        round(((-1)*months_between(trunc(max(when(col('DT_CANC').isNull() & ((col("id_con").isin(['AU','AL'])) | (col("nm_grntor").contains("AUTOMOTRIZ") & col("id_con").isin(['MI','LS','SE'])))), col('DT_LST_BUY')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_lastpurch_auto'),
        round(((-1)*months_between(trunc(max(when(col('DT_CANC').isNull() & (((col("id_con").isin(['RE','SM','HI'])) | (col("nm_grntor").contains("HIPOTECA") & col("id_con").isin(['MI'])) | (col("nm_grntor").contains("BIENES RAICES") & col("id_con").isin(['LS']))))), col('DT_LST_BUY')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_lastpurch_braiz'),
        round(((-1)*months_between(trunc(max(when(col('DT_CANC').isNull() & col("id_con").isin(['CT','CS','HA','PA','PQ','RF','FI','RC','PR','DE','AG','RD','OA','RN','PG','CE'])), col('DT_LST_BUY')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_lastpurch_pfae'),
        round(((-1)*months_between(trunc(max(when(col('DT_CANC').isNull() & (col("nm_grntor").contains("SERVICIOS") & col("id_con").isin(['MI','PS']))), col('DT_LST_BUY')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_lastpurch_servicios'),
        round(((-1)*months_between(trunc(max(when(col('DT_CANC').isNull() & (col("nm_grntor").contains("COMUNICACIONES") & col("id_con").isin(['MI','CL']))), col('DT_LST_BUY')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_lastpurch_comunic'),
        round(((-1)*months_between(trunc(max(when(col('DT_CANC').isNull() & (col("nm_grntor") == "MICROFINANCIERA") & (col("id_con").isin(['MI']))), col('DT_LST_BUY')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_lastpurch_microfinan'),
        round(((-1)*months_between(trunc(max(when(col('DT_CANC').isNull() & (col("id_con") == 'AF')), col('DT_LST_BUY')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_lastpurch_aparatos'),

        round(((-1)*months_between(trunc(max(when(col('DT_CANC').isNull(), col('DT_LST_BUY')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month')))).alias('mob_lastpurch_cliente_banamex'),
        round(((-1)*months_between(trunc(max(when(col('DT_CANC').isNull() & (col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM'))), col('DT_LST_BUY')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_lastpurch_cliente'),
        round(((-1)*months_between(trunc(max(when(col('DT_CANC').isNull() & (~col("nm_grntor").contains('BANAMEX') | ~col("nm_grntor").contains('SOFOM'))), col('DT_LST_BUY')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_lastpurch_no_cliente'),
        # MESES DE ULTIMO PAGO - @KV Variable correcta: DT_LST_PYMT
        round(((-1)*months_between(trunc(max(when(col('DT_CANC').isNull() & (col('TYP_CR') == 'R') & col('id_con').isin(['CC','TE','SC'])), col('DT_LST_PYMT')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_lastpay_tdc_rev'),
        round(((-1)*months_between(trunc(max(when(col('DT_CANC').isNull() & (col('TYP_CR') == 'O') & col('id_con').isin(['CC','TE','SC'])), col('DT_LST_PYMT')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_lastpay_tdc_sinlim'),
        round(((-1)*months_between(trunc(max(when(col('DT_CANC').isNull() & col('ID_CON').isin(['CC','TE','SC'])), col('DT_LST_PYMT')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_lastpay_tdc'),
        round(((-1)*months_between(trunc(max(when(col('DT_CANC').isNull() & (col('ID_CON') == 'PN')), col('DT_LST_PYMT')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_lastpay_nomina'),
        round(((-1)*months_between(trunc(max(when(col('DT_CANC').isNull() & (col('ID_CON') == 'PL')), col('DT_LST_PYMT')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_lastpay_pers'),
        round(((-1)*months_between(trunc(max(when(col('DT_CANC').isNull() & col('ID_CON').isin(['CL','LR']) & (col('nm_grntor') != 'COMUNICACIONES')), col('DT_LST_PYMT')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_lastpay_lincred'),
        # - @KV ajuste de definiciones
        round(((-1)*months_between(trunc(max(when(col('DT_CANC').isNull() & ((col("id_con").isin(['AU','AL'])) | (col("nm_grntor").contains("AUTOMOTRIZ") & col("id_con").isin(['MI','LS','SE'])))), col('DT_LST_PYMT')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_lastpay_auto'),
        round(((-1)*months_between(trunc(max(when(col('DT_CANC').isNull() & ((col("id_con").isin(['RE','SM','HI'])) | (col("nm_grntor").contains("HIPOTECA") & col("id_con").isin(['MI'])) | (col("nm_grntor").contains("BIENES RAICES") & col("id_con").isin(['LS'])))), col('DT_LST_PYMT')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_lastpay_braiz'),
        round(((-1)*months_between(trunc(max(when(col('DT_CANC').isNull() & col("id_con").isin(['CT','CS','HA','PA','PQ','RF','FI','RC','PR','DE','AG','RD','OA','RN','PG','CE'])), col('DT_LST_PYMT')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_lastpay_pfae'),
        round(((-1)*months_between(trunc(max(when(col('DT_CANC').isNull() & (col("nm_grntor").contains("SERVICIOS") & col("id_con").isin(['MI','PS']))), col('DT_LST_PYMT')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_lastpay_servicios'),
        round(((-1)*months_between(trunc(max(when(col('DT_CANC').isNull() & (col("nm_grntor").contains("COMUNICACIONES") & col("id_con").isin(['MI','CL']))), col('DT_LST_PYMT')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_lastpay_comunic'),
        round(((-1)*months_between(trunc(max(when(col('DT_CANC').isNull() & (col("nm_grntor") == "MICROFINANCIERA") & (col("id_con").isin(['MI']))), col('DT_LST_PYMT')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_lastpay_microfinan'),
        round(((-1)*months_between(trunc(max(when(col('DT_CANC').isNull() & (col('id_con') == 'AF')), col('DT_LST_PYMT')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_lastpay_aparatos'),
        round(((-1)*months_between(trunc(max(when(col('DT_CANC').isNull(), col('DT_LST_PYMT')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month')))).alias('mob_lastpay_cliente_banamex'),
        round(((-1)*months_between(trunc(max(when(col('DT_CANC').isNull() & (col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM'))), col('DT_LST_PYMT')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_lastpay_cliente'),
        round(((-1)*months_between(trunc(max(when(col('DT_CANC').isNull() & (~col("nm_grntor").contains('BANAMEX') | ~col("nm_grntor").contains('SOFOM'))), col('DT_LST_PYMT')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_lastpay_no_cliente'),

        # EL CLIENTE FUE MOROSO
        sum(when((col("DT_MOROSITY").isNotNull()), 1).otherwise(0)).alias("flag_morosity"),
        # MESES QUE PASARON PARA QUE FUERA MOROSO VS VINTAGE APERTURA
        round(((-1)*months_between(trunc(max(when(col('DT_MOROSITY').isNotNull() & (col('TYP_CR') == 'R') & col('id_con').isin(['CC','TE','SC'])), col('DT_MOROSITY')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_morosity_tdc_rev'),
        round(((-1)*months_between(trunc(max(when(col('DT_MOROSITY').isNotNull() & (col('TYP_CR') == 'O') & col('id_con').isin(['CC','TE','SC'])), col('DT_MOROSITY')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_morosity_tdc_sinlim'),
        round(((-1)*months_between(trunc(max(when(col('DT_MOROSITY').isNotNull() & col('ID_CON').isin(['CC','TE','SC'])), col('DT_MOROSITY')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_morosity_tdc'),
        round(((-1)*months_between(trunc(max(when(col('DT_MOROSITY').isNotNull() & (col('ID_CON') == 'PN')), col('DT_MOROSITY')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_morosity_nomina'),
        round(((-1)*months_between(trunc(max(when(col('DT_MOROSITY').isNotNull() & (col('ID_CON') == 'PL')), col('DT_MOROSITY')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_morosity_pers'),
        round(((-1)*months_between(trunc(max(when(col('DT_MOROSITY').isNotNull() & col('ID_CON').isin(['CL','LR']) & (col('nm_grntor') != 'COMUNICACIONES')), col('DT_MOROSITY')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_morosity_lincred'),
        # - @KV ajuste de definiciones
        round(((-1)*months_between(trunc(max(when(col('DT_MOROSITY').isNotNull() & ((col("id_con").isin(['AU','AL'])) | (col("nm_grntor").contains("AUTOMOTRIZ") & col("id_con").isin(['MI','LS','SE'])))), col('DT_MOROSITY')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_morosity_auto'),
        round(((-1)*months_between(trunc(max(when(col('DT_MOROSITY').isNotNull() & ((col("id_con").isin(['RE','SM','HI'])) | (col("nm_grntor").contains("HIPOTECA") & col("id_con").isin(['MI'])) | (col("nm_grntor").contains("BIENES RAICES") & col("id_con").isin(['LS'])))), col('DT_MOROSITY')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_morosity_braiz'),
        round(((-1)*months_between(trunc(max(when(col('DT_MOROSITY').isNotNull() & col("id_con").isin(['CT','CS','HA','PA','PQ','RF','FI','RC','PR','DE','AG','RD','OA','RN','PG','CE'])), col('DT_MOROSITY')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_morosity_pfae'),
        round(((-1)*months_between(trunc(max(when(col('DT_MOROSITY').isNotNull() & (col("nm_grntor").contains("SERVICIOS") & col("id_con").isin(['MI','PS']))), col('DT_MOROSITY')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_morosity_servicios'),
        round(((-1)*months_between(trunc(max(when(col('DT_MOROSITY').isNotNull() & (col("nm_grntor").contains("COMUNICACIONES") & col("id_con").isin(['MI','CL']))), col('DT_MOROSITY')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_morosity_comunic'),
        round(((-1)*months_between(trunc(max(when(col('DT_MOROSITY').isNotNull() & (col("nm_grntor") == "MICROFINANCIERA") & (col("id_con").isin(['MI']))), col('DT_MOROSITY')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_morosity_microfinan'),
        round(((-1)*months_between(trunc(max(when(col('DT_MOROSITY').isNotNull() & (col('id_con') == 'AF')), col('DT_MOROSITY')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_morosity_aparatos'),
        round(((-1)*months_between(trunc(max(when(col('DT_MOROSITY').isNotNull(), col('DT_MOROSITY')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month')))).alias('mob_morosity_cliente_banamex'),
        round(((-1)*months_between(trunc(max(when(col('DT_MOROSITY').isNotNull() & (col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM'))), col('DT_MOROSITY')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_morosity_cliente'),
        round(((-1)*months_between(trunc(max(when(col('DT_MOROSITY').isNotNull() & (~col("nm_grntor").contains('BANAMEX') | ~col("nm_grntor").contains('SOFOM'))), col('DT_MOROSITY')).otherwise(lit(None))), 'month'), trunc(first(col('vintage')), 'month'))).alias('mob_morosity_no_cliente')
    )
    ### No admite más de 255 variables - hasta este punto se tienen 249

    # AGRUPADO, CONSTANTES, FUNCIONES Y RATIOS
    intl_agg1 = intl_agg1.withColumn('otros', (col('creditos_reportados')-(col('tdc')+col('nomina')+col('comunicaciones')+col('microfinanciera')+col('personal')+col('automovil')+col('bienes_raices')+col('lineacred')+col('pfae')+col('servicios')+col('aparatos_muebles'))))
    intl_agg1 = intl_agg1.withColumn('sdo_vig_otros', (col('sdo_vig_cliente')-(col('sdo_vig_tdc')+col('sdo_vig_nomina')+col('sdo_vig_comunicaciones')+col('sdo_vig_microfinanciera')+col('sdo_vig_personal')+col('sdo_vig_automovil')+col('sdo_vig_bienes_raices')+col('sdo_vig_lineacred')+col('sdo_vig_pfae')+col('sdo_vig_servicios')+col('sdo_vig_aparatos_muebles'))))
    intl_agg1 = intl_agg1.withColumn('maxlim_cliente', (greatest(col('maxlim_tdc'),col('maxlim_nomina'),col('maxlim_comunicaciones'),col('maxlim_microfinanciera'),col('maxlim_personal'),col('maxlim_automovil'),col('maxlim_bienes_raices'),col('maxlim_lineacred'),col('maxlim_pfae'),col('maxlim_servicios'),col('maxlim_aparatos_muebles'))))

    # # PORCENTAJE DE CREDITOS ABIERTOS
    intl_agg1 = intl_agg1.withColumn('pctg_open_microfinanciera',when(col('open_cred') > 0, col('open_microfinanciera')/col('open_cred')).otherwise(-1))
    intl_agg1 = intl_agg1.withColumn('pctg_sdo_vig_personal', when(col('sdo_vig_cliente') > 0, col('sdo_vig_personal')/col('sdo_vig_cliente')).otherwise(-1))
    # #
    intl_agg1 = intl_agg1.withColumn('util_tdc_rev', when(col('maxlim_tdc_rev') > 0, col('sdo_vig_tdc_rev')/col('maxlim_tdc_rev')).otherwise(-1))
    intl_agg1 = intl_agg1.withColumn('util_tdc', when(col('maxlim_tdc') > 0, col('sdo_vig_tdc')/col('maxlim_tdc')).otherwise(-1))
    intl_agg1 = intl_agg1.withColumn('util_nomina', when(col('maxlim_nomina') > 0, col('sdo_vig_nomina')/col('maxlim_nomina')).otherwise(-1))
    intl_agg1 = intl_agg1.withColumn('util_comunicaciones', when(col('maxlim_comunicaciones') > 0, col('sdo_vig_comunicaciones')/col('maxlim_comunicaciones')).otherwise(-1))
    intl_agg1 = intl_agg1.withColumn('util_personal', when(col('maxlim_personal') > 0, col('sdo_vig_personal')/col('maxlim_personal')).otherwise(-1))
    intl_agg1 = intl_agg1.withColumn('util_bienes_raices', when(col('maxlim_bienes_raices') > 0, col('sdo_vig_bienes_raices')/col('maxlim_bienes_raices')).otherwise(-1))
    intl_agg1 = intl_agg1.withColumn('util_lineacred', when(col('maxlim_lineacred') > 0, col('sdo_vig_lineacred')/col('maxlim_lineacred')).otherwise(-1))
    intl_agg1 = intl_agg1.withColumn('util_pfae', when(col('maxlim_pfae') > 0, col('sdo_vig_pfae')/col('maxlim_pfae')).otherwise(-1))
    intl_agg1 = intl_agg1.withColumn('util_servicios', when(col('maxlim_servicios') > 0, col('sdo_vig_servicios')/col('maxlim_servicios')).otherwise(-1))
    intl_agg1 = intl_agg1.withColumn('util_aparatos_muebles', when(col('maxlim_aparatos_muebles') > 0, col('sdo_vig_aparatos_muebles')/col('maxlim_aparatos_muebles')).otherwise(-1))
    intl_agg1 = intl_agg1.withColumn('pctg_pymt_microfinanciera',when(col('pago_cliente') > 0, col('pymt_microfinanciera')/col('pago_cliente')).otherwise(-1))
    #@KV - Separar deuda interna vs externa
    intl_agg1 = intl_agg1.withColumn('util_cliente_banamex', when(col('maxlim_cliente_banamex') > 0, col('sdo_vig_cliente_banamex')/col('maxlim_cliente_banamex')).otherwise(-1))
    intl_agg1 = intl_agg1.withColumn('util_cliente_no_banamex', when(col('maxlim_cliente_no_banamex') > 0, col('sdo_vig_cliente_no_banamex')/col('maxlim_cliente_no_banamex')).otherwise(-1))
    # MISSING VALUES (deben ser 52)
    lista=['NEWEST_TDC', 'OLDEST_TDC', 'NEWEST_NOM', 'OLDEST_NOM', 'NEWEST_CP', 'OLDEST_CP', 'NEWEST_COM',
           'OLDEST_COM', 'NEWEST_MF', 'OLDEST_MF',
           'NEWEST_AU', 'OLDEST_AU', 'NEWEST_MORTG', 'OLDEST_MORTG', 'NEWEST_LC', 'OLDEST_LC',
           'ANTQ_FIRSTCRED_Y', 'ANTQ_FIRSTCRED_M', 'ANTQ_sdocero_TDC_REV',
           'ANTQ_sdocero_TDC_SINLIM', 'ANTQ_sdocero_TDC', 'MOB_LASTPURCH_TDC_REV',
           'MOB_LASTPURCH_TDC_SINLIM', 'MOB_LASTPURCH_TDC', 'MOB_LASTPURCH_NOMINA',
           'MOB_LASTPURCH_PERS', 'MOB_LASTPURCH_SERVICIOS', 'MOB_LASTPURCH_MICROF',
           'MOB_LASTPURCH_AUTO', 'MOB_LASTPURCH_BRAIZ', 'MOB_LASTPURCH_LINCRED',
           'MOB_LASTPAY_TDC_REV', 'MOB_LASTPAY_TDC_SINLIM', 'MOB_LASTPAY_TDC',
           'MOB_LASTPAY_NOMINA', 'MOB_LASTPAY_PERS', 'MOB_LASTPAY_SERVICIOS',
           'MOB_LASTPAY_MICROF', 'MOB_LASTPAY_AUTO', 'MOB_LASTPAY_BRAIZ',
           'MOB_LASTPAY_LINCRED', 'PCTG_OPEN_TDC_REV', 'PCTG_OPEN_TDC_SINLIM',
           'PCTG_OPEN_TDC', 'PCTG_OPEN_NOMINA', 'PCTG_OPEN_COMUNICACIONES',
           'PCTG_OPEN_MICROFINANCIERA', 'PCTG_OPEN_PERSONAL', 'PCTG_OPEN_AUTOMOVIL',
           'PCTG_OPEN_BIENES_RAICES', 'PCTG_OPEN_LINEACRED', 'PCTG_OPEN_OTROS']
    final=[el.lower() for el in lista if el.lower() in intl_agg1.columns]
    intl_agg1 = intl_agg1.fillna(-1, subset=final)
    return intl_agg1


@curry
def agg_intl2(intl2):
    # typ_cr : I,M -> M
    # typ_cr : O,R -> Z
    intl2=intl2.withColumn("no_pymt_freq",when((col("no_pymt_freq").isNull()) & (col("typ_cr").isin("I","M")),"M").\
        otherwise(when((col("no_pymt_freq").isNull()) & (col("typ_cr").isin("O",
        "R")),"Z").otherwise(col("no_pymt_freq"))))
    intl2=intl2.withColumn("curr_mob_cliente",
        when(col('IND_CURR_MOP') == '0',1)
        .when(col('IND_CURR_MOP')=='1',2)
        .when(col('IND_CURR_MOP').isin(['2','3','4']),3)
        .when(col('IND_CURR_MOP').isin(['5','6','7']),4)
        .when(col('IND_CURR_MOP').isin(['96','97','99']),5)
        .otherwise(0))

    intl2=intl2.withColumn("curr_mob_cliente_last_24",
        when(col('IND_WRST_MOP_24_MTH') == '0',1)
        .when(col('IND_WRST_MOP_24_MTH')=='1',2)
        .when(col('IND_WRST_MOP_24_MTH').isin(['2','3','4']),3)
        .when(col('IND_WRST_MOP_24_MTH').isin(['5','6','7','8','9']),4)
        .otherwise(0))

    intl2=intl2.withColumn("calif_bureau_cliente",
        when(col('IND_CALIFICATION') == 'E',4)
        .when(col('IND_CALIFICATION')=='B',3)
        .when(col('IND_CALIFICATION').isin(['R','N']),2)
        .when(col('IND_CALIFICATION').isin(['P','M']),1)
        .otherwise(0))

    intl2=intl2.withColumnRenamed("id_ref","id_ref2")
    intl2=intl2.withColumnRenamed("id_seq","id_seq2")
    intl2=intl2.withColumnRenamed("vintage","vintage2")

    intl_agg2 = intl2.select("*").groupBy('id_ref2','id_seq2','vintage2').agg(
        # MESES QUE PASARON PARA QUE FUERA MOROSO VS ULTIMO PAGO
        round(((-1)*months_between(trunc(max(when(col('DT_MOROSITY').isNotNull() & (col('DT_RCNT_PYMT_HIST').isNotNull()) & (col('TYP_CR') == 'R') & col('id_con').isin(['CC','TE','SC'])), col('DT_RCNT_PYMT_HIST')).otherwise(lit(None))), 'month'),trunc(first(col('DT_MOROSITY')), 'month'))).alias('mob_rec_morosity_tdc_rev'),
        round(((-1)*months_between(trunc(max(when(col('DT_MOROSITY').isNotNull() & (col('DT_RCNT_PYMT_HIST').isNotNull()) & (col('TYP_CR') == 'O') & col('id_con').isin(['CC','TE','SC'])), col('DT_RCNT_PYMT_HIST')).otherwise(lit(None))), 'month'),trunc(first(col('DT_MOROSITY')), 'month'))).alias('mob_rec_morosity_tdc_sinlim'),
        round(((-1)*months_between(trunc(max(when(col('DT_MOROSITY').isNotNull() & (col('DT_RCNT_PYMT_HIST').isNotNull()) & col('ID_CON').isin(['CC','TE','SC'])), col('DT_RCNT_PYMT_HIST')).otherwise(lit(None))), 'month'),trunc(first(col('DT_MOROSITY')), 'month'))).alias('mob_rec_morosity_tdc'),
        round(((-1)*months_between(trunc(max(when(col('DT_MOROSITY').isNotNull() & (col('DT_RCNT_PYMT_HIST').isNotNull()) & (col('ID_CON') == 'PN')), col('DT_RCNT_PYMT_HIST')).otherwise(lit(None))), 'month'),trunc(first(col('DT_MOROSITY')), 'month'))).alias('mob_rec_morosity_nomina'),
        round(((-1)*months_between(trunc(max(when(col('DT_MOROSITY').isNotNull() & (col('DT_RCNT_PYMT_HIST').isNotNull()) & (col('ID_CON') == 'PL')), col('DT_RCNT_PYMT_HIST')).otherwise(lit(None))), 'month'),trunc(first(col('DT_MOROSITY')), 'month'))).alias('mob_rec_morosity_pers'),
        round(((-1)*months_between(trunc(max(when(col('DT_MOROSITY').isNotNull() & (col('DT_RCNT_PYMT_HIST').isNotNull()) & col('ID_CON').isin(['CL','LR']) & (col('nm_grntor') != 'COMUNICACIONES')), col('DT_RCNT_PYMT_HIST')).otherwise(lit(None))), 'month'),trunc(first(col('DT_MOROSITY')), 'month'))).alias('mob_rec_morosity_lincred'),
        # - @KV ajuste de definiciones
        round(((-1)*months_between(trunc(max(when(col('DT_MOROSITY').isNotNull() & ((col("id_con").isin(['AU','AL'])) | (col("nm_grntor").contains("AUTOMOTRIZ") & col("id_con").isin(['MI','LS','SE'])))), col('DT_RCNT_PYMT_HIST')).otherwise(lit(None))), 'month'),trunc(first(col('DT_MOROSITY')), 'month'))).alias('mob_rec_morosity_auto'),
        round(((-1)*months_between(trunc(max(when(col('DT_MOROSITY').isNotNull() & ((col("id_con").isin(['RE','SM','HI'])) | (col("nm_grntor").contains("HIPOTECA") & col("id_con").isin(['MI'])) | (col("nm_grntor").contains("BIENES RAICES") & col("id_con").isin(['LS'])))), col('DT_RCNT_PYMT_HIST')).otherwise(lit(None))), 'month'),trunc(first(col('DT_MOROSITY')), 'month'))).alias('mob_rec_morosity_braiz'),
        round(((-1)*months_between(trunc(max(when(col('DT_MOROSITY').isNotNull() & col("id_con").isin(['CT','CS','HA','PA','PQ','RF','FI','RC','PR','DE','AG','RD','OA','RN','PG','CE'])), col('DT_RCNT_PYMT_HIST')).otherwise(lit(None))), 'month'),trunc(first(col('DT_MOROSITY')), 'month'))).alias('mob_rec_morosity_pfae'),
        round(((-1)*months_between(trunc(max(when(col('DT_MOROSITY').isNotNull() & (col("nm_grntor").contains("SERVICIOS") & col("id_con").isin(['MI','PS']))), col('DT_RCNT_PYMT_HIST')).otherwise(lit(None))), 'month'),trunc(first(col('DT_MOROSITY')), 'month'))).alias('mob_rec_morosity_servicios'),
        round(((-1)*months_between(trunc(max(when(col('DT_MOROSITY').isNotNull() & (col("nm_grntor").contains("COMUNICACIONES") & col("id_con").isin(['MI','CL']))), col('DT_RCNT_PYMT_HIST')).otherwise(lit(None))), 'month'),trunc(first(col('DT_MOROSITY')), 'month'))).alias('mob_rec_morosity_comunic'),
        round(((-1)*months_between(trunc(max(when(col('DT_MOROSITY').isNotNull() & (col("nm_grntor") == "MICROFINANCIERA") & (col("id_con").isin(['MI']))), col('DT_RCNT_PYMT_HIST')).otherwise(lit(None))), 'month'),trunc(first(col('DT_MOROSITY')), 'month'))).alias('mob_rec_morosity_microfinan'),
        round(((-1)*months_between(trunc(max(when(col('DT_MOROSITY').isNotNull() & (col('id_con') == 'AF')), col('DT_RCNT_PYMT_HIST')).otherwise(lit(None))), 'month'),trunc(first(col('DT_MOROSITY')), 'month'))).alias('mob_rec_morosity_aparatos'),
        round(((-1)*months_between(trunc(max(when(col('DT_MOROSITY').isNotNull(), col('DT_RCNT_PYMT_HIST')).otherwise(lit(None))), 'month'),trunc(first(col('DT_MOROSITY')), 'month')))).alias('mob_rec_morosity_cliente_banamex'),
        round(((-1)*months_between(trunc(max(when(col('DT_MOROSITY').isNotNull() & (col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM'))), col('DT_RCNT_PYMT_HIST')).otherwise(lit(None))), 'month'),trunc(first(col('DT_MOROSITY')), 'month'))).alias('mob_rec_morosity_cliente'),
        round(((-1)*months_between(trunc(max(when(col('DT_MOROSITY').isNotNull() & (~col("nm_grntor").contains('BANAMEX') | ~col("nm_grntor").contains('SOFOM'))), col('DT_RCNT_PYMT_HIST')).otherwise(lit(None))), 'month'),trunc(first(col('DT_MOROSITY')), 'month'))).alias('mob_rec_morosity_no_cliente'),
        # SALDO MOROSO
        sum(when((col("typ_cr") == 'R') & col('id_con').isin(['CC','TE','SC']), col('AMT_MOROSITY')).otherwise(0)).alias('sdo_moroso_tdc_rev'),
        sum(when((col("typ_cr") == 'O') & col('id_con').isin(['CC','TE','SC']), col('AMT_MOROSITY')).otherwise(0)).alias('sdo_moroso_tdc_sinlim'),
        sum(when(col("id_con").isin(['CC','TE','SC']), col('AMT_MOROSITY')).otherwise(0)).alias('sdo_moroso_tdc'),
        sum(when((col("id_con") == 'PN'), col('AMT_MOROSITY')).otherwise(0)).alias('sdo_moroso_nomina'),
        sum(when((col("id_con") == 'PL'), col('AMT_MOROSITY')).otherwise(0)).alias('sdo_moroso_personal'),
        sum(when(col("id_con").isin(['CL','LR']) & (col('nm_grntor') != 'COMUNICACIONES'), col('AMT_MOROSITY')).otherwise(0)).alias('sdo_moroso_lineacred'),
        # @KV Ajuste de definiciones
        sum(when((col("id_con").isin(['AU','AL'])) | (col("nm_grntor").contains("AUTOMOTRIZ")) & col("id_con").isin(['MI','LS','SE']), col('AMT_MOROSITY')).otherwise(0)).alias('sdo_moroso_automovil'),
        sum(when(((col("id_con").isin(['RE','SM','HI'])) | (col("nm_grntor").contains("HIPOTECA") & col("id_con").isin(['MI'])) | (col("nm_grntor").contains("BIENES RAICES") & col("id_con").isin(['LS']))), col('AMT_MOROSITY')).otherwise(0)).alias('sdo_moroso_bienes_raices'),
        sum(when(col("id_con").isin(['CT','CS','HA','PA','PQ','RF','FI','RC','PR','DE','AG','RD','OA','RN','PG','CE']), col('AMT_MOROSITY')).otherwise(0)).alias('sdo_moroso_pfae'),
        sum(when((col("nm_grntor").contains("SERVICIOS")) & (col("id_con").isin(['MI','PS'])), col('AMT_MOROSITY')).otherwise(0)).alias('sdo_moroso_servicios'),
        sum(when((col("nm_grntor").contains("COMUNICACIONES")) & (col("id_con").isin(['MI','CL'])), col('AMT_MOROSITY')).otherwise(0)).alias('sdo_moroso_comunicaciones'),
        sum(when((col("nm_grntor") == "MICROFINANCIERA") & (col("id_con").isin(['MI'])), col('AMT_MOROSITY')).otherwise(0)).alias('sdo_moroso_microfinanciera'),
        sum(when((col("id_con") == "AF"), col('AMT_MOROSITY')).otherwise(0)).alias('sdo_moroso_aparatos_muebles'),
        sum(col("AMT_MOROSITY")).alias("sdo_moroso_cliente"),
        sum(when((col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM')),col('AMT_MOROSITY')).otherwise(0)).alias('sdo_moroso_cliente_banamex'),
        sum(when((~col("nm_grntor").contains('BANAMEX') | ~col("nm_grntor").contains('SOFOM')),col('AMT_MOROSITY')).otherwise(0)).alias('sdo_moroso_cliente_no_banamex'),
        # MESES DEL ULTIMO PAGO # SALDO VENCIDO -
        sum(when((col("typ_cr") == 'R') & col('id_con').isin(['CC','TE','SC']), col('NO_MTH_LST_PYMT')).otherwise(0)).alias('month_lastpay_tdc_rev'),
        sum(when((col("typ_cr") == 'O') & col('id_con').isin(['CC','TE','SC']), col('NO_MTH_LST_PYMT')).otherwise(0)).alias('month_lastpay_tdc_sinlim'),
        sum(when(col("id_con").isin(['CC','TE','SC']), col('NO_MTH_LST_PYMT')).otherwise(0)).alias('month_lastpay_tdc'),
        sum(when((col("id_con") == 'PN'), col('NO_MTH_LST_PYMT')).otherwise(0)).alias('month_lastpay_nomina'),
        sum(when((col("id_con") == 'PL'), col('NO_MTH_LST_PYMT')).otherwise(0)).alias('month_lastpay_personal'),
        sum(when(col("id_con").isin(['CL','LR']) & (col('nm_grntor') != 'COMUNICACIONES'), col('NO_MTH_LST_PYMT')).otherwise(0)).alias('month_lastpay_lineacred'),
        # @KV Ajuste de definiciones
        sum(when((col("id_con").isin(['AU','AL'])) | (col("nm_grntor").contains("AUTOMOTRIZ")) & col("id_con").isin(['MI','LS','SE']), col('NO_MTH_LST_PYMT')).otherwise(0)).alias('month_lastpay_automovil'),
        sum(when(((col("id_con").isin(['RE','SM','HI'])) | (col("nm_grntor").contains("HIPOTECA") & col("id_con").isin(['MI'])) | (col("nm_grntor").contains("BIENES RAICES") & col("id_con").isin(['LS']))), col('NO_MTH_LST_PYMT')).otherwise(0)).alias('month_lastpay_bienes_raices'),
        sum(when(col("id_con").isin(['CT','CS','HA','PA','PQ','RF','FI','RC','PR','DE','AG','RD','OA','RN','PG','CE']), col('NO_MTH_LST_PYMT')).otherwise(0)).alias('month_lastpay_pfae'),
        sum(when((col("nm_grntor").contains("SERVICIOS")) & (col("id_con").isin(['MI','PS'])), col('NO_MTH_LST_PYMT')).otherwise(0)).alias('month_lastpay_servicios'),
        sum(when((col("nm_grntor").contains("COMUNICACIONES")) & (col("id_con").isin(['MI','CL'])), col('NO_MTH_LST_PYMT')).otherwise(0)).alias('month_lastpay_comunicaciones'),
        sum(when((col("nm_grntor") == "MICROFINANCIERA") & (col("id_con").isin(['MI'])), col('NO_MTH_LST_PYMT')).otherwise(0)).alias('month_lastpay_microfinanciera'),
        sum(when((col("id_con") == "AF"), col('NO_MTH_LST_PYMT')).otherwise(0)).alias('month_lastpay_aparatos_muebles'),
        sum(col("NO_MTH_LST_PYMT")).alias("month_lastpay_cliente"),
        sum(when((col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM')),col('NO_MTH_LST_PYMT')).otherwise(0)).alias('month_lastpay_cliente_banamex'),
        sum(when((~col("nm_grntor").contains('BANAMEX') | ~col("nm_grntor").contains('SOFOM')),col('NO_MTH_LST_PYMT')).otherwise(0)).alias('month_lastpay_cliente_no_banamex'),
        # NUMERO DE PAGOS VENCIDOS
        sum(when((col("typ_cr") == 'R') & col('id_con').isin(['CC','TE','SC']), col('NO_OUT_DT_PYMTS')).otherwise(0)).alias('out_pay_tdc_rev'),
        sum(when((col("typ_cr") == 'O') & col('id_con').isin(['CC','TE','SC']), col('NO_OUT_DT_PYMTS')).otherwise(0)).alias('out_pay_tdc_sinlim'),
        sum(when(col("id_con").isin(['CC','TE','SC']), col('NO_OUT_DT_PYMTS')).otherwise(0)).alias('out_pay_tdc'),
        sum(when((col("id_con") == 'PN'), col('NO_OUT_DT_PYMTS')).otherwise(0)).alias('out_pay_nomina'),
        sum(when((col("id_con") == 'PL'), col('NO_OUT_DT_PYMTS')).otherwise(0)).alias('out_pay_personal'),
        sum(when(col("id_con").isin(['CL','LR']) & (col('nm_grntor') != 'COMUNICACIONES'), col('NO_OUT_DT_PYMTS')).otherwise(0)).alias('out_pay_lineacred'),
        # @KV Ajuste de definiciones
        sum(when((col("id_con").isin(['AU','AL'])) | (col("nm_grntor").contains("AUTOMOTRIZ")) & col("id_con").isin(['MI','LS','SE']), col('NO_OUT_DT_PYMTS')).otherwise(0)).alias('out_pay_automovil'),
        sum(when(((col("id_con").isin(['RE','SM','HI'])) | (col("nm_grntor").contains("HIPOTECA") & col("id_con").isin(['MI'])) | (col("nm_grntor").contains("BIENES RAICES") & col("id_con").isin(['LS']))), col('NO_OUT_DT_PYMTS')).otherwise(0)).alias('out_pay_bienes_raices'),
        sum(when(col("id_con").isin(['CT','CS','HA','PA','PQ','RF','FI','RC','PR','DE','AG','RD','OA','RN','PG','CE']), col('NO_OUT_DT_PYMTS')).otherwise(0)).alias('out_pay_pfae'),
        sum(when((col("nm_grntor").contains("SERVICIOS")) & (col("id_con").isin(['MI','PS'])), col('NO_OUT_DT_PYMTS')).otherwise(0)).alias('out_pay_servicios'),
        sum(when((col("nm_grntor").contains("COMUNICACIONES")) & (col("id_con").isin(['MI','CL'])), col('NO_OUT_DT_PYMTS')).otherwise(0)).alias('out_pay_comunicaciones'),
        sum(when((col("nm_grntor") == "MICROFINANCIERA") & (col("id_con").isin(['MI'])), col('NO_OUT_DT_PYMTS')).otherwise(0)).alias('out_pay_microfinanciera'),
        sum(when((col("id_con") == "AF"), col('NO_OUT_DT_PYMTS')).otherwise(0)).alias('out_pay_aparatos_muebles'),
        sum(col("NO_OUT_DT_PYMTS")).alias("out_pay_cliente"),
        sum(when((col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM')),col('NO_OUT_DT_PYMTS')).otherwise(0)).alias('out_pay_cliente_banamex'),
        sum(when((~col("nm_grntor").contains('BANAMEX') | ~col("nm_grntor").contains('SOFOM')),col('NO_OUT_DT_PYMTS')).otherwise(0)).alias('out_pay_cliente_no_banamex'),
        # NUMERO DE PAGOS
        sum(when((col("typ_cr") == 'R') & col('id_con').isin(['CC','TE','SC']), col('NO_PYMTS')).otherwise(0)).alias('pay_tdc_rev'),
        sum(when((col("typ_cr") == 'O') & col('id_con').isin(['CC','TE','SC']), col('NO_PYMTS')).otherwise(0)).alias('pay_tdc_sinlim'),
        sum(when(col("id_con").isin(['CC','TE','SC']), col('NO_PYMTS')).otherwise(0)).alias('pay_tdc'),
        sum(when((col("id_con") == 'PN'), col('NO_PYMTS')).otherwise(0)).alias('pay_nomina'),
        sum(when((col("id_con") == 'PL'), col('NO_PYMTS')).otherwise(0)).alias('pay_personal'),
        sum(when(col("id_con").isin(['CL','LR']) & (col('nm_grntor') != 'COMUNICACIONES'), col('NO_PYMTS')).otherwise(0)).alias('pay_lineacred'),
        # @KV Ajuste de definiciones
        sum(when((col("id_con").isin(['AU','AL'])) | (col("nm_grntor").contains("AUTOMOTRIZ")) & col("id_con").isin(['MI','LS','SE']), col('NO_PYMTS')).otherwise(0)).alias('pay_automovil'),
        sum(when(((col("id_con").isin(['RE','SM','HI'])) | (col("nm_grntor").contains("HIPOTECA") & col("id_con").isin(['MI'])) | (col("nm_grntor").contains("BIENES RAICES") & col("id_con").isin(['LS']))), col('NO_PYMTS')).otherwise(0)).alias('pay_bienes_raices'),
        sum(when(col("id_con").isin(['CT','CS','HA','PA','PQ','RF','FI','RC','PR','DE','AG','RD','OA','RN','PG','CE']), col('NO_PYMTS')).otherwise(0)).alias('pay_pfae'),
        sum(when((col("nm_grntor").contains("SERVICIOS")) & (col("id_con").isin(['MI','PS'])), col('NO_PYMTS')).otherwise(0)).alias('pay_servicios'),
        sum(when((col("nm_grntor").contains("COMUNICACIONES")) & (col("id_con").isin(['MI','CL'])), col('NO_PYMTS')).otherwise(0)).alias('pay_comunicaciones'),
        sum(when((col("nm_grntor") == "MICROFINANCIERA") & (col("id_con").isin(['MI'])), col('NO_PYMTS')).otherwise(0)).alias('pay_microfinanciera'),
        sum(when((col("id_con") == "AF"), col('NO_PYMTS')).otherwise(0)).alias('pay_aparatos_muebles'),
        sum(col("NO_PYMTS")).alias("pay_cliente"),
        sum(when((col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM')),col('NO_PYMTS')).otherwise(0)).alias('pay_cliente_banamex'),
        sum(when((~col("nm_grntor").contains('BANAMEX') | ~col("nm_grntor").contains('SOFOM')),col('NO_PYMTS')).otherwise(0)).alias('pay_cliente_no_banamex'),
        #@KV NUMERO DE ATRASOS EN 6M
        sum(when((col("typ_cr") == 'R') & col('id_con').isin(['CC','TE','SC']), col('NO_LATES_6_MTH')).otherwise(0)).alias('lates_6m_tdc_rev'),
        sum(when((col("typ_cr") == 'O') & col('id_con').isin(['CC','TE','SC']), col('NO_LATES_6_MTH')).otherwise(0)).alias('lates_6m_tdc_sinlim'),
        sum(when(col("id_con").isin(['CC','TE','SC']), col('NO_LATES_6_MTH')).otherwise(0)).alias('lates_6m_tdc'),
        sum(when((col("id_con") == 'PN'), col('NO_LATES_6_MTH')).otherwise(0)).alias('lates_6m_nomina'),
        sum(when((col("id_con") == 'PL'), col('NO_LATES_6_MTH')).otherwise(0)).alias('lates_6m_personal'),
        sum(when(col("id_con").isin(['CL','LR']) & (col('nm_grntor') != 'COMUNICACIONES'), col('NO_LATES_6_MTH')).otherwise(0)).alias('lates_6m_lineacred'),
        sum(when((col("id_con").isin(['AU','AL'])) | (col("nm_grntor").contains("AUTOMOTRIZ")) & col("id_con").isin(['MI','LS','SE']), col('NO_LATES_6_MTH')).otherwise(0)).alias('lates_6m_automovil'),
        sum(when(((col("id_con").isin(['RE','SM','HI'])) | (col("nm_grntor").contains("HIPOTECA") & col("id_con").isin(['MI'])) | (col("nm_grntor").contains("BIENES RAICES") & col("id_con").isin(['LS']))), col('NO_LATES_6_MTH')).otherwise(0)).alias('lates_6m_bienes_raices'),
        sum(when(col("id_con").isin(['CT','CS','HA','PA','PQ','RF','FI','RC','PR','DE','AG','RD','OA','RN','PG','CE']), col('NO_LATES_6_MTH')).otherwise(0)).alias('lates_6m_pfae'),
        sum(when((col("nm_grntor").contains("SERVICIOS")) & (col("id_con").isin(['MI','PS'])), col('NO_LATES_6_MTH')).otherwise(0)).alias('lates_6m_servicios'),
        sum(when((col("nm_grntor").contains("COMUNICACIONES")) & (col("id_con").isin(['MI','CL'])), col('NO_LATES_6_MTH')).otherwise(0)).alias('lates_6m_comunicaciones'),
        sum(when((col("nm_grntor") == "MICROFINANCIERA") & (col("id_con").isin(['MI'])), col('NO_LATES_6_MTH')).otherwise(0)).alias('lates_6m_microfinanciera'),
        sum(when((col("id_con") == "AF"), col('NO_LATES_6_MTH')).otherwise(0)).alias('lates_6m_aparatos_muebles'),
        sum(col("NO_LATES_6_MTH")).alias("lates_6m_cliente"),
        sum(when((col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM')),col('NO_LATES_6_MTH')).otherwise(0)).alias('lates_6m_cliente_banamex'),
        sum(when((~col("nm_grntor").contains('BANAMEX') | ~col("nm_grntor").contains('SOFOM')),col('NO_LATES_6_MTH')).otherwise(0)).alias('lates_6m_cliente_no_banamex'),
        #@KV NUMERO DE ATRASOS EN 12M
        sum(when((col("typ_cr") == 'R') & col('id_con').isin(['CC','TE','SC']), col('NO_LATES_12_MTH')).otherwise(0)).alias('lates_12m_tdc_rev'),
        sum(when((col("typ_cr") == 'O') & col('id_con').isin(['CC','TE','SC']), col('NO_LATES_12_MTH')).otherwise(0)).alias('lates_12m_tdc_sinlim'),
        sum(when(col("id_con").isin(['CC','TE','SC']), col('NO_LATES_12_MTH')).otherwise(0)).alias('lates_12m_tdc'),
        sum(when((col("id_con") == 'PN'), col('NO_LATES_12_MTH')).otherwise(0)).alias('lates_12m_nomina'),
        sum(when((col("id_con") == 'PL'), col('NO_LATES_12_MTH')).otherwise(0)).alias('lates_12m_personal'),
        sum(when(col("id_con").isin(['CL','LR']) & (col('nm_grntor') != 'COMUNICACIONES'), col('NO_LATES_12_MTH')).otherwise(0)).alias('lates_12m_lineacred'),
        sum(when((col("id_con").isin(['AU','AL'])) | (col("nm_grntor").contains("AUTOMOTRIZ")) & col("id_con").isin(['MI','LS','SE']), col('NO_LATES_12_MTH')).otherwise(0)).alias('lates_12m_automovil'),
        sum(when(((col("id_con").isin(['RE','SM','HI'])) | (col("nm_grntor").contains("HIPOTECA") & col("id_con").isin(['MI'])) | (col("nm_grntor").contains("BIENES RAICES") & col("id_con").isin(['LS']))), col('NO_LATES_12_MTH')).otherwise(0)).alias('lates_12m_bienes_raices'),
        sum(when(col("id_con").isin(['CT','CS','HA','PA','PQ','RF','FI','RC','PR','DE','AG','RD','OA','RN','PG','CE']), col('NO_LATES_12_MTH')).otherwise(0)).alias('lates_12m_pfae'),
        sum(when((col("nm_grntor").contains("SERVICIOS")) & (col("id_con").isin(['MI','PS'])), col('NO_LATES_12_MTH')).otherwise(0)).alias('lates_12m_servicios'),
        sum(when((col("nm_grntor").contains("COMUNICACIONES")) & (col("id_con").isin(['MI','CL'])), col('NO_LATES_12_MTH')).otherwise(0)).alias('lates_12m_comunicaciones'),
        sum(when((col("nm_grntor") == "MICROFINANCIERA") & (col("id_con").isin(['MI'])), col('NO_LATES_12_MTH')).otherwise(0)).alias('lates_12m_microfinanciera'),
        sum(when((col("id_con") == "AF"), col('NO_LATES_12_MTH')).otherwise(0)).alias('lates_12m_aparatos_muebles'),
        sum(col("NO_LATES_12_MTH")).alias("lates_12m_cliente"),
        sum(when((col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM')),col('NO_LATES_12_MTH')).otherwise(0)).alias('lates_12m_cliente_banamex'),
        sum(when((~col("nm_grntor").contains('BANAMEX') | ~col("nm_grntor").contains('SOFOM')),col('NO_LATES_12_MTH')).otherwise(0)).alias('lates_12m_cliente_no_banamex'),
        #@KV NUMERO DE ATRASOS EN 24M
        sum(when((col("typ_cr") == 'R') & col('id_con').isin(['CC','TE','SC']), col('NO_LATES_24_MTH')).otherwise(0)).alias('lates_24m_tdc_rev'),
        sum(when((col("typ_cr") == 'O') & col('id_con').isin(['CC','TE','SC']), col('NO_LATES_24_MTH')).otherwise(0)).alias('lates_24m_tdc_sinlim'),
        sum(when(col("id_con").isin(['CC','TE','SC']), col('NO_LATES_24_MTH')).otherwise(0)).alias('lates_24m_tdc'),
        sum(when((col("id_con") == 'PN'), col('NO_LATES_24_MTH')).otherwise(0)).alias('lates_24m_nomina'),
        sum(when((col("id_con") == 'PL'), col('NO_LATES_24_MTH')).otherwise(0)).alias('lates_24m_personal'),
        sum(when(col("id_con").isin(['CL','LR']) & (col('nm_grntor') != 'COMUNICACIONES'), col('NO_LATES_24_MTH')).otherwise(0)).alias('lates_24m_lineacred'),
        sum(when((col("id_con").isin(['AU','AL'])) | (col("nm_grntor").contains("AUTOMOTRIZ")) & col("id_con").isin(['MI','LS','SE']), col('NO_LATES_24_MTH')).otherwise(0)).alias('lates_24m_automovil'),
        sum(when(((col("id_con").isin(['RE','SM','HI'])) | (col("nm_grntor").contains("HIPOTECA") & col("id_con").isin(['MI'])) | (col("nm_grntor").contains("BIENES RAICES") & col("id_con").isin(['LS']))), col('NO_LATES_24_MTH')).otherwise(0)).alias('lates_24m_bienes_raices'),
        sum(when(col("id_con").isin(['CT','CS','HA','PA','PQ','RF','FI','RC','PR','DE','AG','RD','OA','RN','PG','CE']), col('NO_LATES_24_MTH')).otherwise(0)).alias('lates_24m_pfae'),
        sum(when((col("nm_grntor").contains("SERVICIOS")) & (col("id_con").isin(['MI','PS'])), col('NO_LATES_24_MTH')).otherwise(0)).alias('lates_24m_servicios'),
        sum(when((col("nm_grntor").contains("COMUNICACIONES")) & (col("id_con").isin(['MI','CL'])), col('NO_LATES_24_MTH')).otherwise(0)).alias('lates_24m_comunicaciones'),
        sum(when((col("nm_grntor") == "MICROFINANCIERA") & (col("id_con").isin(['MI'])), col('NO_LATES_24_MTH')).otherwise(0)).alias('lates_24m_microfinanciera'),
        sum(when((col("id_con") == "AF"), col('NO_LATES_24_MTH')).otherwise(0)).alias('lates_24m_aparatos_muebles'),
        sum(col("NO_LATES_24_MTH")).alias("lates_24m_cliente"),
        sum(when((col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM')),col('NO_LATES_24_MTH')).otherwise(0)).alias('lates_24m_cliente_banamex'),
        sum(when((~col("nm_grntor").contains('BANAMEX') | ~col("nm_grntor").contains('SOFOM')),col('NO_LATES_24_MTH')).otherwise(0)).alias('lates_24m_cliente_no_banamex'),

        #@KV CALIFICACION DE BURÓ - MAX
        max(when((col("calif_bureau_cliente").isNotNull()) & (col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM')), col("calif_bureau_cliente")).otherwise(-1)).alias("max_calf_bureau_cliente_banamex"),
        max(when((col("calif_bureau_cliente").isNotNull()) & (~col("nm_grntor").contains('BANAMEX') | ~col("nm_grntor").contains('SOFOM')), col("calif_bureau_cliente")).otherwise(-1)).alias("max_calf_bureau_cliente_no_banamex"),
        max(when((col("calif_bureau_cliente").isNotNull()), col("calif_bureau_cliente")).otherwise(-1)).alias("max_calf_bureau_cliente"),
        #@KV CALIFICACION DE BURÓ - MINB
        min(when((col("calif_bureau_cliente").isNotNull()) & (col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM')), col("calif_bureau_cliente")).otherwise(-1)).alias("min_calf_bureau_cliente_banamex"),
        min(when((col("calif_bureau_cliente").isNotNull()) & (~col("nm_grntor").contains('BANAMEX') | ~col("nm_grntor").contains('SOFOM')), col("calif_bureau_cliente")).otherwise(-1)).alias("min_calf_bureau_cliente_no_banamex"),
        min(when((col("calif_bureau_cliente").isNotNull()), col("calif_bureau_cliente")).otherwise(-1)).alias("min_calf_bureau_cliente"),

        # Numero de mobs
        max(when((col("curr_mob_cliente").isNotNull()) & (col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM')), col("curr_mob_cliente")).otherwise(-1)).alias("max_curr_mob_bmx_cliente"),
        max(when((col("curr_mob_cliente").isNotNull()) & (~col("nm_grntor").contains('BANAMEX') | ~col("nm_grntor").contains('SOFOM')), col("curr_mob_cliente")).otherwise(-1)).alias("max_curr_mob_no_bmx_cliente"),
        max(when((col("curr_mob_cliente").isNotNull()), col("curr_mob_cliente")).otherwise(-1)).alias("max_curr_mob_cliente"),
        min(when((col("curr_mob_cliente").isNotNull()) & (col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM')), col("curr_mob_cliente")).otherwise(-1)).alias("min_curr_mob_bmx_cliente"),
        min(when((col("curr_mob_cliente").isNotNull()) & (~col("nm_grntor").contains('BANAMEX') | ~col("nm_grntor").contains('SOFOM')), col("curr_mob_cliente")).otherwise(-1)).alias("min_curr_mob_no_bmx_cliente"),
        min(when((col("curr_mob_cliente").isNotNull()), col("curr_mob_cliente")).otherwise(-1)).alias("min_curr_mob_cliente"),

        max(when((col("curr_mob_cliente_last_24").isNotNull()) & (col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM')), col("curr_mob_cliente_last_24")).otherwise(-1)).alias("max_curr_mob_bmx_cliente_l24"),
        max(when((col("curr_mob_cliente_last_24").isNotNull()) & (~col("nm_grntor").contains('BANAMEX') | ~col("nm_grntor").contains('SOFOM')), col("curr_mob_cliente_last_24")).otherwise(-1)).alias("max_curr_mob_no_bmx_cliente_l24"),
        max(when((col("curr_mob_cliente_last_24").isNotNull()), col("curr_mob_cliente_last_24")).otherwise(-1)).alias("max_curr_mob_cliente_l24"),
        min(when((col("curr_mob_cliente_last_24").isNotNull()) & (col("nm_grntor").contains('BANAMEX') | col("nm_grntor").contains('SOFOM')), col("curr_mob_cliente_last_24")).otherwise(-1)).alias("min_curr_mob_bmx_cliente_l24"),
        min(when((col("curr_mob_cliente_last_24").isNotNull()) & (~col("nm_grntor").contains('BANAMEX') | ~col("nm_grntor").contains('SOFOM')), col("curr_mob_cliente_last_24")).otherwise(-1)).alias("min_curr_mob_no_bmx_cliente_l24"),
        min(when((col("curr_mob_cliente_last_24").isNotNull()), col("curr_mob_cliente_last_24")).otherwise(-1)).alias("min_curr_mob_cliente_l24"),
        sum(col("AMT_CURR_REMN")).alias("sdo_vig_cliente2")
    )
    intl_agg2 = intl_agg2.withColumn('pctg_sdo_moroso_cliente', when(col('sdo_vig_cliente2') > 0, col('sdo_moroso_cliente')/col('sdo_vig_cliente2')).otherwise(-1))
    intl_agg2 = intl_agg2.withColumn('pctg_sdo_moroso_cliente_banamex', when(col('sdo_vig_cliente2') > 0, col('sdo_moroso_cliente_banamex')/col('sdo_vig_cliente2')).otherwise(-1))
    intl_agg2 = intl_agg2.withColumn('pctg_sdo_moroso_cliente_no_banamex', when(col('sdo_vig_cliente2') > 0, col('sdo_moroso_cliente_no_banamex')/col('sdo_vig_cliente2')).otherwise(-1))
    intl_agg2 = intl_agg2.withColumn('pct_outp_tdc_rev', when(col('pay_tdc_rev') > 0, col('out_pay_tdc_rev')/col('pay_tdc_rev')).otherwise(-1))
    intl_agg2 = intl_agg2.withColumn('pct_outp_tdc', when(col('pay_tdc') > 0, col('out_pay_tdc')/col('pay_tdc')).otherwise(-1))
    intl_agg2 = intl_agg2.withColumn('pct_outp_nomina', when(col('pay_nomina') > 0, col('out_pay_nomina')/col('pay_nomina')).otherwise(-1))
    intl_agg2 = intl_agg2.withColumn('pct_outp_comunicaciones', when(col('pay_comunicaciones') > 0, col('out_pay_comunicaciones')/col('pay_comunicaciones')).otherwise(-1))
    intl_agg2 = intl_agg2.withColumn('pct_outp_personal', when(col('pay_personal') > 0, col('out_pay_personal')/col('pay_personal')).otherwise(-1))
    intl_agg2 = intl_agg2.withColumn('pct_outp_bienes_raices', when(col('pay_bienes_raices') > 0, col('out_pay_bienes_raices')/col('pay_bienes_raices')).otherwise(-1))
    intl_agg2 = intl_agg2.withColumn('pct_outp_lineacred', when(col('pay_lineacred') > 0, col('out_pay_lineacred')/col('pay_lineacred')).otherwise(-1))
    intl_agg2 = intl_agg2.withColumn('pct_outp_pfae', when(col('pay_pfae') > 0, col('out_pay_pfae')/col('pay_pfae')).otherwise(-1))
    intl_agg2 = intl_agg2.withColumn('pct_outp_servicios', when(col('pay_servicios') > 0, col('out_pay_servicios')/col('pay_servicios')).otherwise(-1))
    intl_agg2 = intl_agg2.withColumn('pct_outp_aparatos_muebles', when(col('pay_aparatos_muebles') > 0, col('out_pay_aparatos_muebles')/col('pay_aparatos_muebles')).otherwise(-1))
    intl_agg2 = intl_agg2.withColumn('pct_outp_cliente_banamex', when(col('pay_cliente_banamex') > 0, col('out_pay_cliente_banamex')/col('pay_cliente_banamex')).otherwise(-1))
    intl_agg2 = intl_agg2.withColumn('pct_outp_cliente_no_banamex', when(col('pay_cliente_no_banamex') > 0, col('out_pay_cliente_no_banamex')/col('pay_cliente_no_banamex')).otherwise(-1))
    # MISSING VALUES (deben ser 52)
    lista=['NEWEST_TDC', 'OLDEST_TDC', 'NEWEST_NOM', 'OLDEST_NOM', 'NEWEST_CP', 'OLDEST_CP', 'NEWEST_COM',
           'OLDEST_COM', 'NEWEST_MF', 'OLDEST_MF',
           'NEWEST_AU', 'OLDEST_AU', 'NEWEST_MORTG', 'OLDEST_MORTG', 'NEWEST_LC', 'OLDEST_LC',
           'ANTQ_FIRSTCRED_Y', 'ANTQ_FIRSTCRED_M', 'ANTQ_sdocero_TDC_REV',
           'ANTQ_sdocero_TDC_SINLIM', 'ANTQ_sdocero_TDC', 'MOB_LASTPURCH_TDC_REV',
           'MOB_LASTPURCH_TDC_SINLIM', 'MOB_LASTPURCH_TDC', 'MOB_LASTPURCH_NOMINA',
           'MOB_LASTPURCH_PERS', 'MOB_LASTPURCH_SERVICIOS', 'MOB_LASTPURCH_MICROF',
           'MOB_LASTPURCH_AUTO', 'MOB_LASTPURCH_BRAIZ', 'MOB_LASTPURCH_LINCRED',
           'MOB_LASTPAY_TDC_REV', 'MOB_LASTPAY_TDC_SINLIM', 'MOB_LASTPAY_TDC',
           'MOB_LASTPAY_NOMINA', 'MOB_LASTPAY_PERS', 'MOB_LASTPAY_SERVICIOS',
           'MOB_LASTPAY_MICROF', 'MOB_LASTPAY_AUTO', 'MOB_LASTPAY_BRAIZ',
           'MOB_LASTPAY_LINCRED', 'PCTG_OPEN_TDC_REV', 'PCTG_OPEN_TDC_SINLIM',
           'PCTG_OPEN_TDC', 'PCTG_OPEN_NOMINA', 'PCTG_OPEN_COMUNICACIONES',
           'PCTG_OPEN_MICROFINANCIERA', 'PCTG_OPEN_PERSONAL', 'PCTG_OPEN_AUTOMOVIL',
           'PCTG_OPEN_BIENES_RAICES', 'PCTG_OPEN_LINEACRED', 'PCTG_OPEN_OTROS']
    final2=[el.lower() for el in lista if el.lower() in intl_agg2.columns]
    intl_agg2 = intl_agg2.fillna(-1, subset=final2)
    return intl_agg2
