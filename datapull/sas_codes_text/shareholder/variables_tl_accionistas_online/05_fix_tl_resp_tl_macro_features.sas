
%MACRO CALCVARS(DATAFRAME);

PROC SQL;
CREATE TABLE VARS_TL AS
SELECT

    ID_REF,
    ID_SEQ,

/*==============================================================*/
/* BASES NECESARIAS PARA RATIOS                                  */
/*==============================================================*/
SUM(ABIERTA) AS TOTCTAS_A,
SUM(CASE WHEN ABIERTA=1 AND UTILIZACION GE 0.8 THEN 1 ELSE 0 END) AS ACTAS_UTI80MAS,
SUM(CASE WHEN ABIERTA=1 THEN MAXLINEA ELSE 0 END) AS ASUMLINEA,

/*==============================================================*/
/* 1. APCTCTAS_UTI80MAS                                          */
/*==============================================================*/
%SQLRatio(
    Var = APCTCTAS_UTI80MAS,
    z_numerator = (CALCULATED ACTAS_UTI80MAS),
    z_denominator = (CALCULATED TOTCTAS_A)
),

/*==============================================================*/
/* 2. TCTASABU12MTRAAMO0BMX0                                     */
/*==============================================================*/
SUM(CASE WHEN CTradeAmo='Amo0Bmx0' THEN ID_ABIERTAS_12M ELSE 0 END) AS TCTASABU12MTRAAMO0BMX0,

/*==============================================================*/
/* 3. ASUMMXSDOV_HIP0                                            */
/*==============================================================*/
SUM(CASE WHEN F_HIPO=0 AND ABIERTA=1 AND F_SDOVEN=1 THEN MAXSDO ELSE 0 END) AS ASUMMXSDOV_HIP0,

/*==============================================================*/
/* 4. MAXUTI_TRASUNSBMX0                                         */
/*==============================================================*/
MAX(CASE WHEN CTradeSec='SUnSBmx0' THEN UTILIZACION ELSE . END) AS MAXUTI_TRASUNSBMX0,

/*==============================================================*/
/* 5. CTSINCAT9M_TRAREV1BMX0_A                                   */
/*==============================================================*/
SUM(CASE WHEN ABIERTA=1 AND NOINCATR9M GT 0 AND CTradeRev='Rev1Bmx0' THEN 1 ELSE 0 END) AS CTSINCAT9M_TRAREV1BMX0_A,

/*==============================================================*/
/* 6. CTAS_MOP_PUNT2MASTRAAMO1BMX0                               */
/*==============================================================*/
SUM(CASE WHEN IND_CURR_MOP GE 2 AND CTradeAmo='Amo1Bmx0' THEN 1 ELSE 0 END) AS CTAS_MOP_PUNT2MASTRAAMO1BMX0,

/*==============================================================*/
/* BASE PARA APCTSDOVLIN_TRASER0BMX0                             */
/*==============================================================*/
SUM(CASE WHEN CTradeSer='Ser0Bmx0' AND ABIERTA=1 AND F_SDOVEN=1 THEN MAXSDO ELSE 0 END) AS ASUMMXSDOV_TRASER0BMX0,

/*==============================================================*/
/* 7. APCTSDOVLIN_TRASER0BMX0                                    */
/*==============================================================*/
%SQLRatio(
    Var = APCTSDOVLIN_TRASER0BMX0,
    z_numerator = (CALCULATED ASUMMXSDOV_TRASER0BMX0),
    z_denominator = (CALCULATED ASUMLINEA)
),

/*==============================================================*/
/* BASES PARA PCTCTAS_MOPP2MASCRE1                               */
/*==============================================================*/
SUM(CASE WHEN IND_CURR_MOP GE 2 AND F_CREDITICIO=1 THEN 1 ELSE 0 END) AS CTAS_MOP_PUNT2MASCRE1,
SUM(CASE WHEN F_CREDITICIO=1 THEN 1 ELSE 0 END) AS CTAS_CRE1,

/*==============================================================*/
/* 8. PCTCTAS_MOPP2MASCRE1                                       */
/*==============================================================*/
%SQLRatio(
    Var = PCTCTAS_MOPP2MASCRE1,
    z_numerator = (CALCULATED CTAS_MOP_PUNT2MASCRE1),
    z_denominator = (CALCULATED CTAS_CRE1)
),

/*==============================================================*/
/* 9. APROUTI_TRASUNSBMX1                                        */
/*==============================================================*/
MEAN(CASE WHEN CTradeSec='SUnSBmx1' AND ABIERTA=1 THEN UTILIZACION ELSE . END) AS APROUTI_TRASUNSBMX1,

/*==============================================================*/
/*10. TCTASABU6MAMO0                                             */
/*==============================================================*/
SUM(CASE WHEN F_AMORTIZABLE=0 THEN ID_ABIERTAS_6M ELSE 0 END) AS TCTASABU6MAMO0,

/*==============================================================*/
/*11. MAX_DEL_ST_18M_TRACRE1BMX1                                 */
/*==============================================================*/
MAX(CASE WHEN CTradeCre='Cre1Bmx1' THEN MAX_DEL_ST_18M ELSE . END) AS MAX_DEL_ST_18M_TRACRE1BMX1,

/*==============================================================*/
/*12. PROUTI_HIP0                                                */
/*==============================================================*/
MEAN(CASE WHEN F_HIPO=0 THEN UTILIZACION ELSE . END) AS PROUTI_HIP0,

/*==============================================================*/
/*13. MEAN_DEL_ST_12M_TRASER0BMX1                                */
/*==============================================================*/
MEAN(CASE WHEN CTradeSer='Ser0Bmx1' THEN MEAN_DEL_ST_12M ELSE . END) AS MEAN_DEL_ST_12M_TRASER0BMX1,

/*==============================================================*/
/*14. AMAXUTI_TRASUNSBMX0                                        */
/*==============================================================*/
MAX(CASE WHEN CTradeSec='SUnSBmx0' AND ABIERTA=1 THEN UTILIZACION ELSE . END) AS AMAXUTI_TRASUNSBMX0,

/*==============================================================*/
/*15. PROLINEA_PER0                                              */
/*==============================================================*/
MEAN(CASE WHEN F_PER=0 THEN MAXLINEA ELSE . END) AS PROLINEA_PER0,

/*==============================================================*/
/*16. APROLINEA_PER0                                             */
/*==============================================================*/
MEAN(CASE WHEN F_PER=0 AND ABIERTA=1 THEN MAXLINEA ELSE . END) AS APROLINEA_PER0,

/*==============================================================*/
/*17. TCTASABU9MPER0                                             */
/*==============================================================*/
SUM(CASE WHEN F_PER=0 THEN ID_ABIERTAS_9M ELSE 0 END) AS TCTASABU9MPER0,

/*==============================================================*/
/*18. CSUMLINEA_TRACRE0BMX0                                      */
/*==============================================================*/
SUM(CASE WHEN CTradeCre='Cre0Bmx0' AND ABIERTA=0 THEN MAXLINEA ELSE . END) AS CSUMLINEA_TRACRE0BMX0,

/*==============================================================*/
/*19. MEAN_DEL_LW_18M_PER0                                       */
/*==============================================================*/
MEAN(CASE WHEN F_PER=0 THEN MEAN_DEL_LW_18M ELSE . END) AS MEAN_DEL_LW_18M_PER0,

/*==============================================================*/
/*20. APROUTI_TRAAMO0BMX0                                        */
/*==============================================================*/
MEAN(CASE WHEN CTradeAmo='Amo0Bmx0' AND ABIERTA=1 THEN UTILIZACION ELSE . END) AS APROUTI_TRAAMO0BMX0,

/*==============================================================*/
/*21. CTAS_MOP_PUNT8MASTRAAMO0BMX0                               */
/*==============================================================*/
SUM(CASE WHEN IND_CURR_MOP GE 8 AND CTradeAmo='Amo0Bmx0' THEN 1 ELSE 0 END) AS CTAS_MOP_PUNT8MASTRAAMO0BMX0,

/*==============================================================*/
/*22. MAXUTI_TRARV21BMX0                                         */
/*==============================================================*/
MAX(CASE WHEN CTradeRev2='Rv21Bmx0' THEN UTILIZACION ELSE . END) AS MAXUTI_TRARV21BMX0,

/*==============================================================*/
/*23. MAX_DEL_EW_24M_TRAAMO1BMX0                                 */
/*==============================================================*/
MAX(CASE WHEN CTradeAmo='Amo1Bmx0' THEN MAX_DEL_EW_24M ELSE . END) AS MAX_DEL_EW_24M_TRAAMO1BMX0

FROM &DATAFRAME
WHERE NOT MISSING(ID_REF)

GROUP BY
    ID_REF,
    ID_SEQ
;

QUIT;

%MEND;

%CALCVARS(_TLPREP_);
