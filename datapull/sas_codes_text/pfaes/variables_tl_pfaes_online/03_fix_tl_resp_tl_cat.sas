
%LET LAMBDA = 0.05;

%macro calc_ratio100e(var,z_numerator,z_denominator) ;

    if &z_numerator  = . and &z_denominator  = .  then &&var. = -9999900; else
    if &z_numerator  = . and &z_denominator <= 0  then &&var. = -9999901; else
    if &z_numerator  = . and &z_denominator  > 0  then &&var. = -9999902; else
    if &z_numerator <=0  and &z_denominator  = .  then &&var. = -9999910; else
    if &z_numerator <=0  and &z_denominator <= 0  then &&var. = -9999911; else
    if &z_numerator  >0  and &z_denominator  = .  then &&var. = -9999920; else
    if &z_numerator  >0  and &z_denominator <= 0  then &&var. = -9999921; else
&&var. = int(&z_numerator / &z_denominator *100) /100;
%mend;


DATA _TLPREP_;
    SET _TLKEYS_2 (Rename=(IND_CURR_MOP =_MOP_Chr_));

    IF TYP IN ('0', '1'); /* TU & CC */

    Length ABIERTA F_SDOVEN ID_CIERRE_3M ID_CIERRE_6M ID_CIERRE_9M ID_CIERRE_12M ID_CIERRE_18M
           ID_CIERRE_24M ID_CIERRE_24MAS
           ID_ABIERTAS_3M ID_ABIERTAS_6M ID_ABIERTAS_9M ID_ABIERTAS_12M ID_ABIERTAS_18M
           ID_ABIERTAS_24M ID_ABIERTAS_24MAS
           F_HIPO F_AUTO F_REV F_AMX F_PER F_NOM F_OTR F_SERVICIOS F_CREDITICIO F_AMORTIZABLE
           F_TDC
           F_BANAMEX 3

           IQ_DATE MESES_REPORTE
           NOATR3M
           NOATR6M
           NOINCATR12M
           NOATR18M
           DT_CANC DT_OPEN DT_RPT DT_BUR_UPD /*POSTED_DATE*/ 4

           CTradeAmo CTradeHip CTradeSec $8.
           Secure $3.
           ;

    /*Not consider next trades:
        a.Disputed Account (AD & SC)
        b.Fraud no attributable to consumer (FN)
        c.Lost / Stolen (LS)
    */
    If ID_OBSVN In ('AD' 'SC' 'FN' 'LS') Or (DT_CANC Lt DT_OPEN And Not Missing(DT_CANC)) Then
    Delete;


    IQ_DATE = MIS_DATE; /*Reponder Date:FECHA_APP, Bureau Request Date: MIS_DATE */
    IF MISSING(DT_CANC) THEN ABIERTA = 1;
    ELSE ABIERTA=0;

    MESES_REPORTE= INTCK('MONTH',DT_RPT,IQ_DATE);

    AMT_CURR_REMN = COALESCE(AMT_CURR_REMN,0);       /*SALDO ACTUAL*/
    AMT_MAX_CR = COALESCE(AMT_MAX_CR,0);             /*IMPORTE CREDITO MAXIMO*/
    AMT_CR_LMT = COALESCE(AMT_CR_LMT,0);             /*LIMITE CREDITO*/
    AMT_OUT_DT_REMN = COALESCE(AMT_OUT_DT_REMN,0);   /*SALDO VENCIDO*/

    MAXLINEA = MAX(AMT_MAX_CR,AMT_CR_LMT);
    MAXSDO = MAX(AMT_CURR_REMN,AMT_OUT_DT_REMN);

    IF AMT_OUT_DT_REMN GT 0 THEN F_SDOVEN = 1; ELSE F_SDOVEN = 0;
    IF AMT_OUT_DT_REMN GT 0 AND AMT_OUT_DT_REMN GT AMT_CURR_REMN
        THEN MAXSDOVEN = MAXSDO;
    ELSE MAXSDOVEN = AMT_OUT_DT_REMN;
    IF MAXLINEA LE 1 AND MAXSDO GT 1 THEN MAXLINEA = MAXSDO;
    IF MAXLINEA NOT IN (0, .) THEN DO;
        %calc_ratio100e(var = UTILIZACION, z_numerator = MAXSDO, z_denominator = MAXLINEA)
    End;

    /*HISTORICO DE PAGOS*/
    FORMAT HIST_PAGOS_BANAMEX $24.;

    IF MESES_REPORTE > 24 THEN HIST_PAGOS_BANAMEX='XXXXXXXXXXXXXXXXXXXXXXXX';
    ELSE IF MESES_REPORTE = 0  THEN HIST_PAGOS_BANAMEX=PYMTS_HIST;
    ELSE IF MESES_REPORTE = 1  THEN HIST_PAGOS_BANAMEX=CAT('X',SUBSTR(PYMTS_HIST,1,LENGTH
(PYMTS_HIST)));
    ELSE DO;
        HIST_PAGOS_BANAMEX='X';

        DO I=2 TO 24;
            IF I <= MESES_REPORTE THEN HIST_PAGOS_BANAMEX=CAT(SUBSTR(HIST_PAGOS_BANAMEX,1,LENGTH
(HIST_PAGOS_BANAMEX)),'X');
            ELSE DO;
                J=I-MESES_REPORTE;

                IF MISSING(PYMTS_HIST) OR J>LENGTH(PYMTS_HIST) THEN P="";
                ELSE P =SUBSTR(PYMTS_HIST,J,1);

                HIST_PAGOS_BANAMEX=CAT(SUBSTR(HIST_PAGOS_BANAMEX,1,LENGTH(HIST_PAGOS_BANAMEX)),
P);
            END;
        END;
    END;

    DROP J P I;

    /*LOGICA HECTOR DE PAGOS*/

    ARRAY HIST[24] $2. _TEMPORARY_;
    ARRAY ATRH [24] ;
    ARRAY N_ATR [24] ;
    ARRAY DEL_LW[24] ;
    ARRAY DEL_EW[24] ;

    IF NOT MISSING(HIST_PAGOS_BANAMEX) AND NOT MISSING(HIST_PAGOS_BANAMEX) THEN DO;

        INCATR = 0;
        C = 0;

        DO I = 1 TO DIM(HIST);
            HIST[I] = SUBSTR(HIST_PAGOS_BANAMEX,I,1);
            IF HIST[I] IN("0") THEN DO;
                ATRH[I] = 0;
                DEL_LW[I] = 0;
                DEL_EW[I] = 0 ;
            END;
            ELSE IF HIST[I] IN("M" "-" "" "D" "X" "U") THEN DO;
                ATRH[I] = .;
                DEL_LW[I] = .;
                DEL_EW[I] = .;
            END;
            ELSE DO;
                ATRH[I] = INPUT(HIST[I],8.) ;
                DEL_LW[I] = INPUT(HIST[I],8.)/I ;
                DEL_EW[I] = EXP(-&LAMBDA * (I-1)) * INPUT(HIST[I],8.) ;
            END;

            IF ATRH[I] GT 1 THEN DO;
                N_ATR[I] = 1;
            END;
            ELSE IF ATRH[I] EQ 1 THEN DO;
                N_ATR[I] = 0;
            END;
            ELSE DO;
                N_ATR[I] = 0;
            END;

            If ATRH[I] Gt 0 Then C + 1;

            IF I GT 1 AND ATRH[I] GT 0 THEN DO;
                IF ATRH[I - 1] > ATRH[I] THEN INCATR = INCATR + 1;
            END;

            IF I = 3 THEN DO;
                NOATR3M = SUM(OF N_ATR[*]);
            END;
            IF I = 6 THEN DO;
                NOATR6M = SUM(OF N_ATR[*]);
            END;
            IF I = 12 THEN DO;
                NOINCATR12M = INCATR;
                MEAN_DEL_LW_12M = Sum(OF DEL_LW[*])/ C;
            END;
            IF I = 18 THEN DO;
                NOATR18M = SUM(OF N_ATR[*]);
                MEAN_DEL_EW_18M = Sum(OF DEL_EW[*])/ C;
            END;
            IF I = 24 THEN DO;
                MEAN_DEL_EW_24M = Sum(OF DEL_EW[*])/ C;
            END;
        END;
        IF (MISSING(NOATR6M) OR MISSING(NOATR18M)) AND NOT MISSING (NOATR3M) THEN DO;
            NOATR6M =NOATR3M;
        END;

    END; /*NOT MISSING ITERA*/

    If TYP_CR EQ "R" or ID_CON in ("CC") THEN F_REV = 1;
    Else F_REV = 0;

    IF NM_GRNTOR IN ("CIA Q OTORGA", "CIA Q' OTORGA") AND TYP_CR = 'O' THEN F_AMX = 1; /*
*Fixed*/
    Else F_AMX = 0;

    IF ID_CON IN("PN") THEN F_NOM = 1;
    Else F_NOM = 0;

    If TYP_CR = 'M' OR (TYP_CR = 'I' AND ID_CON='RE') Then F_HIPO = 1;
    Else F_HIPO = 0;

    IF  (INDEX(NM_GRNTOR,'BANAMEX') > 0 AND ID_CON IN ('AU', 'LS', 'RV', 'AL'))OR
        (NM_GRNTOR = 'AUTOMOTRIZ' OR (NM_GRNTOR = 'BANCO' AND ID_CON IN ('AU', 'LS', 'RV',
        'AL'))) Then F_AUTO = 1;
    Else F_AUTO = 0;

    IF  (index(NM_GRNTOR,'BANAMEX') > 0 and TYP_CR = 'R' and ID_CON ='CC') OR
        (TYP_CR = 'R' and ID_CON in ('CC', 'CL')) THEN F_TDC = 1;
    Else F_TDC = 0;

    If (TYP_CR = 'I' and index(NM_GRNTOR,'BANAMEX') > 0 and ID_CON in ('PL', 'CL', 'LR', 'SE',
    'SG', 'CS', 'US', 'RC', 'PR', 'PQ', 'ST', 'HI')) OR
       (TYP_CR = 'R' and index(NM_GRNTOR,'BANAMEX') > 0 and ID_CON in ('PL', 'LR', 'SE',
       'SG', 'CS', 'US', 'RC', 'PR', 'PQ', 'ST', 'HI')) OR
       (TYP_CR = 'I' and NM_GRNTOR in ('FINANCIERA','TIENDA COMERCIAL', "CIA Q OTORGA", "CIA
Q' OTORGA")) OR
       (TYP_CR = 'I' and NM_GRNTOR = 'BANCO' and ID_CON in ('PL', 'CL', 'LR', 'SE', 'SG',
       'CS', 'US', 'RC', 'PR', 'PQ', 'ST', 'HI')) OR
       (TYP_CR = 'R' and NM_GRNTOR = 'BANCO' and ID_CON in ('PL', 'LR', 'SE', 'SG', 'CS',
       'US', 'RC', 'PR', 'PQ', 'ST', 'HI'))
       THEN F_PER = 1;
    Else F_PER = 0;

    IF ( (TYP_CR = "I" AND ID_CON IN ("EQ" "PS")) OR
        (TYP_CR = "I" AND ID_CON IN ("CL" "MI") AND NM_GRNTOR EQ "SERVICIOS") OR
        (TYP_CR = "R" AND ID_CON IN ("MI" "UK") AND NM_GRNTOR EQ "SERVICIOS") OR
        (TYP_CR = "R" AND ID_CON IN ("CL") AND NM_GRNTOR IN ("SERVICIOS" "SERVICIO MEDICO"
        "SERVS. GRALES." "COMUNICACIONES")) OR
        (TYP_CR = "O" AND ID_CON IN ("CL" "MI" "PL" "PS") AND NM_GRNTOR IN ("COMUNICACIONES"
        "SERVICIOS")) )And
        F_REV = 0
        THEN F_SERVICIOS = 1; ELSE F_SERVICIOS = 0;


    IF SUM(F_HIPO, F_AUTO, F_TDC, F_REV, F_PER, F_NOM, F_AMX, F_SERVICIOS)= 0 THEN F_OTR = 1;
    Else F_OTR = 0;

    IF MAX(F_HIPO, F_AUTO, /*F_CONSUMO,*/ F_REV, F_PER, F_NOM, F_AMX, F_TDC) = 1 THEN
    F_CREDITICIO = 1; ELSE F_CREDITICIO = 0;
    IF MAX(F_HIPO, F_AUTO, /*F_CONSUMO,*/ F_PER, F_NOM) = 1 THEN F_AMORTIZABLE = 1; ELSE
    F_AMORTIZABLE = 0;

    If MAX(F_HIPO, F_AUTO) = 1 Then Secure = "Sec";
    Else If F_CREDITICIO = 1 Then Secure = "UnS";
    Else Secure = "Oth";


    IF INDEX(NM_GRNTOR,"BANAMEX")>0 THEN F_BANAMEX = 1;
    ELSE F_BANAMEX = 0;

    CTradeSec = Cat("S", Secure, "Bmx", F_BANAMEX);
    CTradeAmo = Cat("Amo", F_AMORTIZABLE, "Bmx", F_BANAMEX);
    CTradeHip = Cat("Hip", F_HIPO, "Bmx", F_BANAMEX);


    DROP I ATRH: N_ATR: DEL_LW: DEL_EW:

        ID_BUR IND_CNTL_GRP NO_ACCT TYP ID_BSUMIT ID_CCY ID_ACCT
        /*ID_REF  ID_SEQ*/ ID_RGST_SEQ IND_RESP NO_PYMTS IND_WRST_MOP_24_MTH
        DT_REMAN_ZERO DT_CALIFICATION
        VAL_ACTV AMT_ACTL_REMN AMT_OUT_DT_REMN AMT_REMN_029 AMT_REMN_059
        AMT_REMN_089 AMT_REMN_119 AMT_REMN_179
        AMT_REMN_180 IND_CASH_PYMT IND_TAKE IND_GIVE IND_BROKE IND_CR_LMT_MN
        AMT_PYMT_MN AMT_CURR_REMN_MN AMT_ACTL_REMN_MN
        AMT_OUT_DT_REMN_MN AMT_MAX_CR_MN AMT_BAD_LATE_MN VAL_CR_LMT VAL_AMT_PYMT
        VAL_CURR_REMN VAL_ACTL_REMN VAL_OUT_DT_REMN
        AMT_MAX_CR_VAL AMT_BAD_LATE_VAL NO_OUT_DT_PYMTS NO_LATES_6_MTH NO_LATES_12_MTH
        NO_LATES_24_MTH ANTIQUITY TM_LMT IND_ACCT_USE
        RATE_EXCH IND_CHALLENGED AMT_AVG_PYMT DESC_WRNT
        NO_6_MTH_1_PDUE NO_12_MTH_1_PDUE NO_24_MTH_1_PDUE NO_6_MTH_2_PDUE
        NO_12_MTH_2_PDUE NO_24_MTH_2_PDUE NO_6_MTH_OVER_2_PDUE
        NO_12_MTH_OVER_2_PDUE NO_24_MTH_OVER_2_PDUE IND_PRECALIFICATION IND_CALIFICATION
        IND_STA TIPO_USD TIPO_UDI
    ;

RUN;
