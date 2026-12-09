/*==============================================================================
PROYECTO: Variables Kaizen (PyME)
AUTOR: Karen Rueda (kr63286)
FECHA: 03-diciembre-2026
DESCRIPCION: Extraer las consultas a D&B de los folios del universo de desarrollo de KAIZEN
==============================================================================*/

* Data Lake;
LIBNAME HIVE HADOOP HOST='bigdataplatform-gcg-prod.lac.nsroot.net'
HDFS_TEMPDIR="/user/cc48846/" /*Carpeta temporal personal */
DBMAX_TEXT=200
sub_char=QUESTIONMARK
uri=
"jdbc:hive2://bigdataplatform-gcg-prod.lac.nsroot.net:10000/;
principal=hive/bigdataplatform-gcg-prod.lac.nsroot.net@LAC.NSROOT.NET;
ssl=true";

/*libname cfcq '/users3/risk/score/RDM_M';*/
libname rdm '/users3/risk/score/RDM_M';

* Pivote;
%LET PIVOTE = RDM.KAIZEN_TTD_KEYS;

* Data out;
%LET DATA_OUT = CFCQ.VARS_DB_CR_KAIZEN_DEP;

* Teradata;
%let usr = xxxxx;
%let pss = "xxxxxxxxxxxxxxxx";

/*
DATA TMP;
SET &DATA_OUT.;
RUN;

DATA RDM.VARS_DB_CR_KAIZEN;
SET &DATA_OUT.;
RUN;


*/
