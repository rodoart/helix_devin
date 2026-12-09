/*--------------------------------------------------------------
    CONFIGURACIÓN INICIAL Y LIBRERÍAS
--------------------------------------------------------------*/
LIBNAME MXLIB_I TERADATA SERVER = EDMMEXP DATABASE =P_MX_CB_EDM_V_I
USER = &usr. PASSWORD = &pss.;

LIBNAME MXLIB_C TERADATA SERVER = EDMMEXP DATABASE =P_MX_CB_EDM_V_C
USER = &usr. PASSWORD = &pss.;

/*--------------------------------------------------------------
    CARGA Y VALIDACIÓN DE DATOS
--------------------------------------------------------------*/
* Conteo de folios;
PROC SQL;
CREATE TABLE VALID_FOLIOS AS SELECT
    SUM(HD) AS HD,
    SUM(EM) AS EM,
    SUM(CR) AS CR,
    SUM(CN) AS CN
FROM &PIVOTE.;
RUN;

/*--------------------------------------------------------------
    PROCESAMIENTO DE DATOS
--------------------------------------------------------------*/

* Folios para consulta;
PROC SORT DATA=&PIVOTE. (WHERE=(ID_REF NE ' ')) NODUPKEY
OUT=FOLIOS_IBC_FINAL
DUPOUT=FOLIOS_IBC_DUP;
BY ID_REF ID_SEQ;
RUN;


* Extraer de tabla INT_IBC_CR_PYME_TXN_D los folios necesarios;
PROC SQL;
CREATE TABLE INT_IBC_CR_PYME_TXN_D AS SELECT
    a.*
FROM MXLIB_C.INT_IBC_CR_PYME_TXN_D as a
inner join FOLIOS_IBC_FINAL as b
on a.id_ref = b.id_ref and a.id_seq=b.id_seq;
QUIT;
/*NOTE: Table WORK.INT_IBC_CR_PYME_TXN_D created, with 1600437 rows and 47 columns.*/
