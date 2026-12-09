/*----------------------------------------
        PROCESAMIENTO DE DATOS
----------------------------------------*/

* Muestra PyME PFAES;
DATA TTD_ACC(KEEP=LLAVE_SISTEMA ID_REF ID_SEQ_HIST TL);
SET RDM.KAIZEN_TTD_ACCIONISTAS;
IF TL = 1;
RUN;


PROC SORT DATA=TTD_ACC NODUPKEY
    OUT=TTD_ACC_NODUP
    DUPOUT=TTD_ACC_DUP;
    BY ID_REF ID_SEQ_HIST;
RUN;


PROC SQL;
CREATE TABLE _TLKEYS_ AS SELECT
    A.*,
    B.*
FROM TTD_ACC_NODUP AS A
LEFT JOIN CI_S.INT_IBC_TL_PYME AS B ON (A.ID_REF = B.ID_REF AND A.ID_SEQ_HIST =B.ID_SEQ);
QUIT;


/*==================
    Tipo de cambio
==================*/

PROC SQL;
CREATE TABLE CONTEO_MONEDA AS SELECT
    ID_CCY,
    COUNT(DISTINCT LLAVE_SISTEMA)
FROM _TLKEYS_
GROUP BY ID_CCY;
QUIT;


* Aplicar conversión;
PROC SQL;
CREATE TABLE _TLKEYS_1 AS SELECT
    A.*,
    B.TIPO_USD,
    C.TIPO_UDI
FROM _TLKEYS_ AS A
LEFT JOIN TIPO_CAMBIO_USD_MES AS B ON (intnx("month",A.DT_RPT,0,"B")) = B.MES_ACTUALIZACION
LEFT JOIN TIPO_CAMBIO_UDI_MES AS C ON (intnx("month",A.DT_RPT,0,"B")) = C.MES_ACTUALIZACION;
QUIT;


data _TLKEYS_2;
set _TLKEYS_1;
if ID_CCY = "US" then AMT_MAX_CR = tipo_usd * AMT_MAX_CR;
if ID_CCY = "UD" then AMT_MAX_CR = tipo_udi * AMT_MAX_CR;

if ID_CCY = "US" then AMT_CR_LMT = tipo_usd * AMT_CR_LMT;
if ID_CCY = "UD" then AMT_CR_LMT = tipo_udi * AMT_CR_LMT;

if ID_CCY = "US" then AMT_PYMT = tipo_usd * AMT_PYMT;
if ID_CCY = "UD" then AMT_PYMT = tipo_udi * AMT_PYMT;

if ID_CCY = "US" then AMT_OUT_DT_REMN = tipo_usd * AMT_OUT_DT_REMN;
if ID_CCY = "UD" then AMT_OUT_DT_REMN = tipo_udi * AMT_OUT_DT_REMN;

if ID_CCY = "US" then AMT_PYMT_MN = tipo_usd * AMT_PYMT_MN;
if ID_CCY = "UD" then AMT_PYMT_MN = tipo_udi * AMT_PYMT_MN;

if ID_CCY = "US" then AMT_CURR_REMN = tipo_usd * AMT_CURR_REMN;
if ID_CCY = "UD" then AMT_CURR_REMN = tipo_udi * AMT_CURR_REMN;

run;
