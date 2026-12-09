
%MACRO CALCVARS(DATAFRAME);

PROC SQL;
CREATE TABLE VARS_TL AS
SELECT

    ID_REF,
    ID_SEQ,

/*==============================================================*/
/* 1. APCTSDOVLIN_HIP0                                           */
/*==============================================================*/
%SQLRatio(
    Var = APCTSDOVLIN_HIP0,
    z_numerator = (
        SUM(
            CASE
                WHEN F_HIPO=0
                    AND ABIERTA=1
                    AND F_SDOVEN=1
                THEN MAXSDO
                ELSE 0
            END
        )
    ),
    z_denominator = (
        SUM(
            CASE
                WHEN ABIERTA=1
                THEN MAXLINEA
                ELSE 0
            END
        )
    )
),

/*==============================================================*/
/* 2. MEANNOATR6M_A                                             */
/*==============================================================*/
MEAN(
    CASE
        WHEN ABIERTA=1
        THEN NOATR6M
        ELSE .
    END
) AS MEANNOATR6M_A,

/*==============================================================*/
/* 3. AUTIL_REV1                                                */
/*==============================================================*/
%SQLRatio(
    Var = AUTIL_REV1,
    z_numerator = (
        SUM(
            CASE
                WHEN F_REV=1
                    AND ABIERTA=1
                THEN MAXSDO
                ELSE .
            END
        )
    ),
    z_denominator = (
        SUM(
            CASE
                WHEN F_REV=1
                    AND ABIERTA=1
                THEN MAXLINEA
                ELSE .
            END
        )
    )
),

/*==============================================================*/
/* 4. MEAN_DEL_EW_24M_REV1                                      */
/*==============================================================*/
MEAN(
    CASE
        WHEN F_REV=1
        THEN MEAN_DEL_EW_24M
        ELSE .
    END
) AS MEAN_DEL_EW_24M_REV1,

/*==============================================================*/
/* 5. APROUTI_SER0                                              */
/*==============================================================*/
MEAN(
    CASE
        WHEN F_SERVICIOS=0
            AND ABIERTA=1
        THEN UTILIZACION
        ELSE .
    END
) AS APROUTI_SER0,

/*==============================================================*/
/* 6. MEAN_DEL_LW_12M_TRAHip0Bmx0                               */
/*==============================================================*/
MEAN(
    CASE
        WHEN CTradeHip='Hip0Bmx0'
        THEN MEAN_DEL_LW_12M
        ELSE .
    END
) AS MEAN_DEL_LW_12M_TRAHip0Bmx0,

/*==============================================================*/
/* 7. APROUTI_AUTO                                              */
/*==============================================================*/
MEAN(
    CASE
        WHEN F_AUTO=0
            AND ABIERTA=1
        THEN UTILIZACION
        ELSE .
    END
) AS APROUTI_AUTO,

/*==============================================================*/
/* 8. MEAN_DEL_EW_18M_REV1                                      */
/*==============================================================*/
MEAN(
    CASE
        WHEN F_REV=1
        THEN MEAN_DEL_EW_18M
        ELSE .
    END
) AS MEAN_DEL_EW_18M_REV1,

/*==============================================================*/
/* 9. PROUTI_TRASUnSBmx1                                        */
/*==============================================================*/
MEAN(
    CASE
        WHEN CTradeSec='SUnSBmx1'
        THEN UTILIZACION
        ELSE .
    END
) AS PROUTI_TRASUnSBmx1,

/*==============================================================*/
/*10. MEAN_DEL_EW_24M_CRE1                                      */
/*==============================================================*/
MEAN(
    CASE
        WHEN F_CREDITICIO=1
        THEN MEAN_DEL_EW_24M
        ELSE .
    END
) AS MEAN_DEL_EW_24M_CRE1,

/*==============================================================*/
/*11. PCTCTASINCAT12M_OTR0_A                                    */
/*==============================================================*/
%SQLRatio(
    Var = PCTCTASINCAT12M_OTR0_A,
    z_numerator = (
        SUM(
            CASE
                WHEN F_OTR=0
                    AND ABIERTA=1
                    AND NOINCATR12M > 0
                THEN 1
                ELSE 0
            END
        )
    ),
    z_denominator = (
        SUM(
            CASE
                WHEN F_OTR=0
                    AND ABIERTA=1
                THEN 1
                ELSE 0
            END
        )
    )
),

/*==============================================================*/
/*12. APROUTI_TRAAmo0Bmx1                                       */
/*==============================================================*/
MEAN(
    CASE
        WHEN CTradeAmo='Amo0Bmx1'
            AND ABIERTA=1
        THEN UTILIZACION
        ELSE .
    END
) AS APROUTI_TRAAmo0Bmx1,

/*==============================================================*/
/*13. MEAN_DEL_EW_24M_TRASUnSBmx1                               */
/*==============================================================*/
MEAN(
    CASE
        WHEN CTradeSec='SUnSBmx1'
        THEN MEAN_DEL_EW_24M
        ELSE .
    END
) AS MEAN_DEL_EW_24M_TRASUnSBmx1

FROM &DATAFRAME
WHERE NOT MISSING(ID_REF)

GROUP BY
    ID_REF,
    ID_SEQ
;

QUIT;

%MEND;

%CALCVARS(_TLPREP_);
