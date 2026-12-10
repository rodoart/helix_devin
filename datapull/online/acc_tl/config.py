import os


## Paths hadoop
# PIVOTS              = "/data/gcgaacqmxpysp/work/hive/gcgaacqmxpysp_work/creditButo_INTL/data/pivot_tables"
PIVOTS              = "/data/gcdismsg/work/hive/pyme/datapull_crp_campania/dp_tl_acc/data/pivot_tables"
WORKING_PATH        = "/data/gcdismsg/work/hive/pyme/datapull_crp_campania/dp_tl_acc"
MODELLING_PATH      = WORKING_PATH + "/modelling"

## Path local dentro de linux
LOCAL_PATH          = "/data/1/gcdism/helix/PYME/code/datapull/acc_tl_mrp"

## Nombre de la pivote, no es necesario cambiar el nombre
NAME_PIVOT          = "pivot"

## Path local donde se almacena los objetos del modelo
PATH_LOCAL_MODEL_OBJECTS = LOCAL_PATH + "/model_objects"

## Input tl en hadoop almacenado como csv
#NAME_INTL           = "/data/gcgaacqmxpysp/work/hive/gcgaacqmxpysp_work/jg01664/inputs/28junio2022.csv"
#NAME_INTL           = "gcgaacqmxpysp_work.DRI_CI_IBC_TL_OCT25"
#NAME_INTL           = "gcgaacqmxpysp_work.DRI_TL_DIC24_JUL25"
#NAME_INTL           = "gcgaacqmxpysp_work.DRI_CI_IBC_TL_OTV3"
#NAME_INTL           = "gcgaacqmxpysp_work.DRI_TL_BOOKINGS_FEB_SEP"
#NAME_INTL           = "gcgaacqmxpysp_work.DRI_TL_1Q_2024"
#NAME_INTL           = "gcgaacqmxpysp_work.KV_DRI_TL_WAIVER_NOV22_MAY23"
#NAME_INTL           = "gcgaacqmxpysp_work.KV_DRI_TL_TARGET_DIGITAL_BLIND"
#NAME_INTL           = "gcgaacqmxpysp_work.DRI_TL_1S_2023"
#NAME_INTL           = "gcgaacqmxpysp_work.DRI_TL_ENE24_NOV24"
#NAME_INTL           = "gcgaacqmxpysp_work.DRI_TL_SAMP_JAN_MAY23"
# NAME_INTL           = "gcgaacqmxpysp_work.HELIX_INT_IBC_TL_PYME_ACC"
NAME_INTL="gcdismsg_staging.helix_pyme_acc_tl"


## Variables de configuracion utilizadas durante el proceso de ejecucion. NO MODIFICAR

# INPUT AS TABLE:
# NAME_TABLE = "gcgaacqmxpysp_work.HELIX_INT_IBC_TL_PYME_ACC"
NAME_TABLE="gcdismsg_staging.helix_pyme_acc_tl"
cons = {
    "NAME_INTL": NAME_INTL,
    "PATH_PIVOT": PIVOTS,
    "NAME_PIVOT": NAME_PIVOT,
    "PATH_HISTORIC": os.path.join(WORKING_PATH, "historic"),
    "PATH_PROCESSED": os.path.join(WORKING_PATH, "processed"),
    "PATH_MODELLING": MODELLING_PATH,
    "PATH_LOCAL_MODEL_OBJECTS": PATH_LOCAL_MODEL_OBJECTS,
    "LOCAL_PATH": LOCAL_PATH,
    "PATH_FEATURES": WORKING_PATH,
    "NAME_TABLE": NAME_TABLE,
    "PARSE_VARS_PATH": LOCAL_PATH + "/data_pull/parse_vars.py",
    "INTL_PULL_APP_LEVEL_PATH": LOCAL_PATH + "/data_pull/intl_pull_appLevel.py",
    "PAYMENTS_H_PATH": LOCAL_PATH + "/data_pull/payments_h.py",
    "MD_INPUTS_PATH": LOCAL_PATH + "/modelling/md_inputs.py",
    "CHECK_MOD_OBJECT_PATH": LOCAL_PATH + "/modelling/check_mod_object.py",
    "SEGMENTACION_PATH": LOCAL_PATH + "/pivots/segmentacion.py",
    "ARCH_SOURCES_PATH": WORKING_PATH + "/arch_data/sources/",
    "MODELLING_INPUTS_PATH": WORKING_PATH + "/modelling_inputs/",
    "MODEL_OBJECTS_FINAL_SOURCES_PATH": MODELLING_PATH + "/model_objects/final/sources/",
    "MODEL_SCORING": MODELLING_PATH + "/model_scoring/",
    "GBM_MOD_6_150_4_08_51_PATH": PATH_LOCAL_MODEL_OBJECTS + "/GBM_Mod_6_150_4_0.8_51",
    "HDP_MODEL_OBJECTS_PATH": MODELLING_PATH + "/model_objects/final/sources/intl"
}
