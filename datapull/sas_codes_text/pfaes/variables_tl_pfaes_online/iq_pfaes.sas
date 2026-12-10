/* IQ PFAES Muestra PyME PFAES;*/
DATA TTD_PFAES_IQ (KEEP=LLAVE_SISTEMA ID_REF ID_SEQ_HIST IQ);
SET RFT.KAIZEN_PFAE_INTL_KEYS;
IF IQ = 1;
RUN;

PROC SORT DATA=TTD_PFAES_IQ NODUPKEY
OUT=TTD_PFAES_NODUP_IQ
DUPOUT=TTD_PFAES_DUP_IQ;
BY ID_REF ID_SEQ_HIST;
RUN;

PROC SQL;
CREATE TABLE _IQKEYS_PFAE AS SELECT
    A.LLAVE_SISTEMA,
    A.ID_REF,
    B.*
FROM TTD_PFAES_NODUP_IQ AS A
LEFT JOIN CI_S.INT_IBC_IQ_PYME AS B ON (A.ID_REF = B.ID_REF AND A.ID_SEQ_HIST = B.ID_SEQ);
QUIT;
/*NOTE: Table WORK._IQKEYS_PFAE created, with 1,759,248 rows and 19 columns.*/

DATA _IQKEYS_PFAE_1;
SET _IQKEYS_PFAE;
Meses_Consulta = Intck("Month", DT_RQST_BUR, MIS_DATE);
Dias_Consulta = Intck("Days", DT_RQST_BUR, MIS_DATE);
RUN;

/*Cálculo de variables*/
Proc SQL;
    Create table KAIZEN_VARS_IQ_PFAE As
        Select LLAVE_SISTEMA,
               ID_REF,
               ID_SEQ,

               Sum(Case When Not Missing(Meses_Consulta) And Meses_Consulta Gt 3 And Meses_Consulta Le 9 Then 1
                   Else 0 End) As No_ConsDe4a9m Length = 4,
               Sum(Case When Not Missing(Dias_Consulta) And Dias_Consulta Le 91 And TYP_CON In ("MI", "UK")
                   Then 1 Else 0 End) As No_Consult91d_CONMIUK Length = 4,
               Sum(Case When Not Missing(Dias_Consulta) And Dias_Consulta Le 181 And TYP_CON In ("MI", "UK")
                   Then 1 Else 0 End) As No_Consult181d_CONMIUK Length = 4

        From _IQKEYS_PFAE_1
        Group By 1,2,3
        Order By 1,2,3;
Quit;

* Validación;
proc sql;
create table validacion_IQ as select
    sum(abs(coalesce(a.No_ConsDe4a9m,0)
        - coalesce(b.No_ConsDe4a9m,0)) > 1e-8)
        as DIF_No_ConsDe4a9m,

    sum(abs(coalesce(a.No_Consult91d_CONMIUK,0)
        - coalesce(b.No_Consult91d_CONMIUK,0)) > 1e-8)
        as DIF_No_Consult91d_CONMIUK,

    sum(abs(coalesce(a.No_Consult181d_CONMIUK,0)
        - coalesce(b.No_Consult181d_CONMIUK,0)) > 1e-8)
        as DIF_No_Consult181d_CONMIUK

from RFT.KAIZEN_VARS_IQ_PFAE a
inner join KAIZEN_VARS_IQ_PFAE b
on a.ID_REF=b.ID_REF
and a.ID_SEQ=b.ID_SEQ;
quit;

/*--------------------------------------------------------------------------------*/

/*--------------------------------------------------------------------------------
Cruce con TTD
--------------------------------------------------------------------------------*/
* Cruzar ID_REF y ID_SEQ de TL para pfaes con tabla TTD;
PROC SORT DATA=RDM.KAIZEN_TTD_FINAL_VF1(KEEP=LLAVE_SISTEMA NUMCLIENTE MES_INFO)
OUT=KAIZEN_TTD_FINAL_VF1_NODUP NODUPKEY;
BY NUMCLIENTE MES_INFO;
RUN;
/*NOTE: There were 35,757 observations read from the data set RDM.KAIZEN_TTD_FINAL_VF1.*/
/*NOTE: 6 observations with duplicate key values were deleted.*/
/*NOTE: The data set WORK.KAIZEN_TTD_FINAL_VF1_NODUP has 35,751 observations and 3 variables.*/

PROC SQL;
CREATE TABLE KAIZEN_TTD_FINAL_VF1_2 AS SELECT
    A.*,
    B.ID_REF,
    B.ID_SEQ_HIST,
    B.IQ
FROM KAIZEN_TTD_FINAL_VF1_NODUP AS A
LEFT JOIN RFT.KAIZEN_PFAE_INTL_KEYS AS B ON (A.LLAVE_SISTEMA = B.LLAVE_SISTEMA)
WHERE B.IQ = 1;
QUIT;
/* CON TL: NOTE: Table WORK.KAIZEN_TTD_FINAL_VF1_2 created, with 18,259 rows and 6 columns.
   CON IQ: NOTE: Table WORK.KAIZEN_TTD_FINAL_VF1_2 created, with 18,346 rows and 6 columns.*/

PROC SQL;
CREATE TABLE KAIZEN_VARS_IQ_PFAE_TTD AS SELECT
    A.*,
    B.*
FROM KAIZEN_TTD_FINAL_VF1_2 AS A
LEFT JOIN KAIZEN_VARS_IQ_PFAE AS B ON (A.ID_REF = B.ID_REF AND A.ID_SEQ_HIST = B.ID_SEQ);
QUIT;
/*NOTE: Table RDM.KAIZEN_VARS_IQ_PFAE_TTD created, with 18,346 rows and 32 columns.*/
