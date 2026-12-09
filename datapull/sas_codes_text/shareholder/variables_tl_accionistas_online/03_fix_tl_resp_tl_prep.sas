
%LET LAMBDA = 0.05;

%macro calc_ratio100e(var,z_numerator,z_denominator) ;
    if &z_numerator = . and &z_denominator = . then &&var. = -9999900; else
    if &z_numerator = . and &z_denominator <= 0 then &&var. = -9999901; else
    if &z_numerator = . and &z_denominator > 0 then &&var. = -9999902; else
    if &z_numerator <=0 and &z_denominator = . then &&var. = -9999910; else
    if &z_numerator <=0 and &z_denominator <= 0 then &&var. = -9999911; else
    if &z_numerator >0 and &z_denominator = . then &&var. = -9999920; else
    if &z_numerator >0 and &z_denominator <= 0 then &&var. = -9999921; else
    &&var. = int(&z_numerator / &z_denominator *100) /100;
%mend;

DATA _TLPREP_;
    SET _TLKEYS_2 (Rename=(IND_CURR_MOP =_MOP_Chr_));

    Length ABIERTA F_SDOVEN ID_ABIERTAS_6M ID_ABIERTAS_9M ID_ABIERTAS_12M
           F_INCATR3M0_MOP2M F_INCATR6M0_MOP2M F_INCATR9M0_MOP2M F_INCATR12M0_MOP2M
           F_INCATR18M0_MOP2M F_INCATR24M0_MOP2M
           F_HIPO F_AUTO F_REV F_AMX F_PER F_NOM F_OTR /*F_CONSUMO*/ F_SERVICIOS F_CREDITICIO
           F_AMORTIZABLE
           F_TDC F_Revolvente
           MCA_FRAUDE MCA_CVEMORA MCA_MUDDY
           MCA_DIRTY MCA_OBSERV F_BANAMEX 3

           IQ_DATE MESES_CIERRE MESES_APERT MESES_REPORTE DIAS_ACTUALIZACION DIAS_APERT
           DIAS_CIERRE IND_CURR_MOP MESES_ULTPAG
           DIAS_DESDEMORMALTA DIAS_APERTURAMORALTA MESES_VIDA MESES_CIERRE MESES_ULTPAG_VIDA
           EXTR_DIAS_CIERRE_T

           MAXMOP3M MINMOP3M NOATR3M NOATR3M_ACID NOINCATR3M NODECATR3M
           MAXMOP6M MINMOP6M NOATR6M NOATR6M_ACID NOINCATR6M NODECATR6M
           MAXMOP9M MINMOP9M NOATR9M NOATR9M_ACID NOINCATR9M NODECATR9M
           MAXMOP12M MINMOP12M NOATR12M NOATR12M_ACID NOINCATR12M NODECATR12M
           MAXMOP18M MINMOP18M NOATR18M NOINCATR18M NODECATR18M
           MAXMOP24M MINMOP24M NOATR24M NOINCATR24M NODECATR24M
           MAXMOPEVER PONDERACION_CVE
           DT_CANC DT_OPEN DT_RPT DT_BUR_UPD 4

           CTradeAmo CTradeAmx CTradeAut CTradeCre CTradeHip CTradeNom CTradeOtr CTradePer
           CTradeRev CTradeRev2 CTradeSer CTradeTdc CTradeSec $8.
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

    MESES_APERT = INTCK('MONTH',DT_OPEN,IQ_DATE, 'C');
    MESES_REPORTE= INTCK('MONTH',DT_RPT,IQ_DATE);

    AMT_CURR_REMN = COALESCE(AMT_CURR_REMN,0); /*SALDO ACTUAL*/
    AMT_MAX_CR = COALESCE(AMT_MAX_CR,0); /*IMPORTE CREDITO MAXIMO*/
    AMT_CR_LMT = COALESCE(AMT_CR_LMT,0); /*LIMITE CREDITO*/
    AMT_OUT_DT_REMN = COALESCE(AMT_OUT_DT_REMN,0); /*SALDO VENCIDO*/

    MAXLINEA = MAX(AMT_MAX_CR,AMT_CR_LMT);
    MAXSDO = MAX(AMT_CURR_REMN,AMT_OUT_DT_REMN);

    IND_CURR_MOP = Compress(_MOP_Chr_,"UR") * 1;

    IF AMT_OUT_DT_REMN GT 0 THEN F_SDOVEN = 1; ELSE F_SDOVEN = 0;
    IF AMT_OUT_DT_REMN GT 0 AND AMT_OUT_DT_REMN GT AMT_CURR_REMN
        THEN MAXSDOVEN = MAXSDO;
    ELSE MAXSDOVEN = AMT_OUT_DT_REMN;
    IF MAXLINEA LE 1 AND MAXSDO GT 1 THEN MAXLINEA = MAXSDO;
    IF MAXLINEA NOT IN (0, .) THEN Do;
        %calc_ratio100e(var = UTILIZACION, z_numerator = MAXSDO, z_denominator = MAXLINEA)
    End;

    IF 0 < MESES_APERT <= 6 THEN ID_ABIERTAS_6M = 1; ELSE ID_ABIERTAS_6M = 0;
    IF 0 < MESES_APERT <= 9 THEN ID_ABIERTAS_9M = 1; ELSE ID_ABIERTAS_9M = 0;
    IF 0 < MESES_APERT <= 12 THEN ID_ABIERTAS_12M = 1; ELSE ID_ABIERTAS_12M = 0;

    /*HISTORICO DE PAGOS*/
    FORMAT HIST_PAGOS_BANAMEX $24.;
    IF MESES_REPORTE > 24 THEN HIST_PAGOS_BANAMEX='XXXXXXXXXXXXXXXXXXXXXXXX';
    ELSE IF MESES_REPORTE = 0 THEN HIST_PAGOS_BANAMEX=PYMTS_HIST;
    ELSE IF MESES_REPORTE = 1 THEN HIST_PAGOS_BANAMEX=CAT('X',SUBSTR(PYMTS_HIST,1,LENGTH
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
                HIST_PAGOS_BANAMEX=CAT(SUBSTR(HIST_PAGOS_BANAMEX,1,LENGTH(HIST_PAGOS_BANAMEX)),P);
            END;
        END;
    END;
    DROP J P I;

    /*LOGICA HECTOR DE PAGOS*/
    ARRAY HIST[24] $2. _TEMPORARY_;
    ARRAY ATRH [24] ;
    ARRAY N_ATR [24] ;
    ARRAY ATRHBIS [24] ;
    ARRAY MOP1 [24];
    ARRAY DEL_LW[24] ;
    ARRAY DEL_EW[24] ;
    ARRAY DEL_ST[24] ;

    IF NOT MISSING(HIST_PAGOS_BANAMEX) AND NOT MISSING(HIST_PAGOS_BANAMEX) THEN DO;
        INCATR = 0;
        DECATR = 0;
        INCATRMOP1 = 0;
        INCATRMOP2M = 0;
        MOP_POB = 0;
        C = 0;

        DO I = 1 TO DIM(HIST);
            HIST[I] = SUBSTR(HIST_PAGOS_BANAMEX,I,1);
            IF HIST[I] IN("0") THEN DO;
                ATRH[I] = 0;
                ATRHBIS[I] = 0;
                DEL_LW[I] = 0;
                DEL_EW[I] = 0;
                DEL_ST[I] = 0;
            END;
            ELSE IF HIST[I] IN("M" "." "" "D" "X" "U") THEN DO;
                ATRH[I] = .;
                ATRHBIS[I] = .;
                DEL_LW[I] = .;
                DEL_EW[I] = .;
                DEL_ST[I] = .;
            END;
            ELSE DO;
                ATRH[I] = INPUT(HIST[I],8.) ;
                ATRHBIS[I] = ATRH[I];
                DEL_LW[I] = INPUT(HIST[I],8.)/I ;
                DEL_EW[I] = EXP(-&LAMBDA * (I-1)) * INPUT(HIST[I],8.) ;
                DEL_ST[I] = HIST[I];
            END;

            IF ATRH[I] GT 1 THEN DO;
                N_ATR[I] = 1;
                MOP1[I] = 0;
                MOP_POB + 1;
            END;
            ELSE IF ATRH[I] EQ 1 THEN DO;
                MOP1[I] = 1;
                N_ATR[I] = 0;
                MOP_POB + 1;
            END;
            ELSE DO;
                N_ATR[I] = 0;
                MOP1[I] = 0;
            END;

            If ATRH[I] Gt 0 Then C + 1;

            IF I GT 1 AND ATRH[I] GT 0 THEN DO;
                IF ATRH[I - 1] > ATRH[I] THEN INCATR = INCATR + 1;
                IF ATRH[I - 1] < ATRH[I] THEN DECATR = DECATR + 1;
            END;

            IF I = 3 THEN DO;
                MAXMOP3M = MAX(OF ATRH[*]);
                MINMOP3M = MIN(OF ATRHBIS[*]);
                *MEAN_MOP_3M = MEAN(OF ATRH[*]);
                MEAN_MOP_3M = Sum(OF ATRH[*]) / C; /*Average Not 0 Values*/
                NOATR3M = SUM(OF N_ATR[*]);
                NOATR3M_ACID = SUM(NOATR3M, IND_CURR_MOP > 1);
                NOMOP1_3M = SUM(OF MOP1[*]);
                NOMOP1_3M_ACID = SUM(NOMOP1_3M, IND_CURR_MOP = 1);
                NOINCATR3M = INCATR;
                NODECATR3M = DECATR;

                If MOP_POB Not In (0, .) Then PCTMOP1_3M = NOMOP1_3M / MOP_POB;
                Else PCTMOP1_3M = .;
                If (MOP_POB + 1) Not In (0, .) Then PCTMOP1_3M_ACID = NOMOP1_3M_ACID /
                    (MOP_POB + 1);
                Else PCTMOP1_3M_ACID = .;

                /*BANDERAS DE INCREMENTOS O SIENDO MOP'S ALTOS*/
                /* IF NOINCATR3M = 0 AND MAXMOP3M = 1 THEN F_INCATR3M0_MOP1 = 1; ELSE
                   F_INCATR3M0_MOP1 = 0; */
                IF NOINCATR3M = 0 AND MAXMOP3M > 1 THEN F_INCATR3M0_MOP2M = 1; ELSE
                    F_INCATR3M0_MOP2M = 0;
            END;
            IF I = 6 THEN DO;
                MAXMOP6M = MAX(OF ATRH[*]);
                MINMOP6M = MIN(OF ATRHBIS[*]);
                *MEAN_MOP_6M = MEAN(OF ATRH[*]);
                MEAN_MOP_6M = Sum(OF ATRH[*]) / C; /*Average Not 0 Values*/
                NOATR6M = SUM(OF N_ATR[*]);
                NOATR6M_ACID = SUM(NOATR6M, IND_CURR_MOP > 1);
                NOMOP1_6M = SUM(OF MOP1[*]);
                NOMOP1_6M_ACID = SUM(NOMOP1_6M, IND_CURR_MOP = 1);
                NOINCATR6M = INCATR;
                NODECATR6M = DECATR;

                If MOP_POB Not In (0, .) Then PCTMOP1_6M = NOMOP1_6M / MOP_POB;
                Else PCTMOP1_6M = .;
                If (MOP_POB + 1) Not In (0, .) Then PCTMOP1_6M_ACID = NOMOP1_6M_ACID /
                    (MOP_POB + 1);
                Else PCTMOP1_6M_ACID = .;

                /*BANDERAS DE INCREMENTOS O SIENDO MOP'S ALTOS*/
                /* IF NOINCATR6M = 0 AND MAXMOP6M = 1 THEN F_INCATR6M0_MOP1 = 1; ELSE
                   F_INCATR6M0_MOP1 = 0; */
                IF NOINCATR6M = 0 AND MAXMOP6M > 1 THEN F_INCATR6M0_MOP2M = 1; ELSE
                    F_INCATR6M0_MOP2M = 0;

                MEAN_DEL_LW_6M = Sum(OF DEL_LW[*])/ C;
                MEAN_DEL_EW_6M = Sum(OF DEL_EW[*])/ C;
                MEAN_DEL_ST_6M = Sum(OF DEL_ST[*])/ C;
                MAX_DEL_LW_6M = MAX(OF DEL_LW[*]);
                MAX_DEL_EW_6M = MAX(OF DEL_EW[*]);
                MAX_DEL_ST_6M = MAX(OF DEL_ST[*]);
            END;
            IF I = 9 THEN DO;
                MAXMOP9M = MAX(OF ATRH[*]);
                MINMOP9M = MIN(OF ATRHBIS[*]);
                MEAN_MOP_9M = Sum(OF ATRH[*])/ C;
                NOATR9M = SUM(OF N_ATR[*]);
                NOATR9M_ACID = SUM(NOATR9M, IND_CURR_MOP > 1);
                NOMOP1_9M = SUM(OF MOP1[*]);
                NOMOP1_9M_ACID = SUM(NOMOP1_9M, IND_CURR_MOP = 1);
                NOINCATR9M = INCATR;
                NODECATR9M = DECATR;

                If MOP_POB Not In (0, .) Then PCTMOP1_9M = NOMOP1_9M / MOP_POB;
                Else PCTMOP1_9M = .;
                If (MOP_POB + 1) Not In (0, .) Then PCTMOP1_9M_ACID = NOMOP1_9M_ACID /
                    (MOP_POB + 1);
                Else PCTMOP1_9M_ACID = .;

                /*BANDERAS DE INCREMENTOS O SIENDO MOP'S ALTOS*/
                /* IF NOINCATR9M = 0 AND MAXMOP9M = 1 THEN F_INCATR9M0_MOP1 = 1; ELSE
                   F_INCATR9M0_MOP1 = 0; */
                IF NOINCATR9M = 0 AND MAXMOP9M > 1 THEN F_INCATR9M0_MOP2M = 1; ELSE
                    F_INCATR9M0_MOP2M = 0;
            END;
            IF I = 12 THEN DO;
                MAXMOP12M = MAX(OF ATRH[*]);
                MINMOP12M = MIN(OF ATRHBIS[*]);
                MEAN_MOP_12M = Sum(OF ATRH[*])/ C;
                NOATR12M = SUM(OF N_ATR[*]);
                NOATR12M_ACID = SUM(NOATR12M, IND_CURR_MOP > 1);
                NOMOP1_12M = SUM(OF MOP1[*]);
                NOMOP1_12M_ACID = SUM(NOMOP1_12M, IND_CURR_MOP = 1);
                NOINCATR12M = INCATR;
                NODECATR12M = DECATR;

                If MOP_POB Not In (0, .) Then PCTMOP1_12M = NOMOP1_12M / MOP_POB;
                Else PCTMOP1_12M = .;
                If (MOP_POB + 1) Not In (0, .) Then PCTMOP1_12M_ACID = NOMOP1_12M_ACID /
                    (MOP_POB + 1);
                Else PCTMOP1_12M_ACID = .;

                /*BANDERAS DE INCREMENTOS O SIENDO MOP'S ALTOS*/
                /* IF NOINCATR12M = 0 AND MAXMOP12M = 1 THEN F_INCATR12M0_MOP1 = 1; ELSE
                   F_INCATR12M0_MOP1 = 0; */
                IF NOINCATR12M = 0 AND MAXMOP12M > 1 THEN F_INCATR12M0_MOP2M = 1; ELSE
                    F_INCATR12M0_MOP2M = 0;

                MEAN_DEL_LW_12M = Sum(OF DEL_LW[*])/ C;
                MEAN_DEL_EW_12M = Sum(OF DEL_EW[*])/ C;
                MEAN_DEL_ST_12M = Sum(OF DEL_ST[*])/ C;
                MAX_DEL_LW_12M = MAX(OF DEL_LW[*]);
                MAX_DEL_EW_12M = MAX(OF DEL_EW[*]);
                MAX_DEL_ST_12M = MAX(OF DEL_ST[*]);
            END;
            IF I = 18 THEN DO;
                MAXMOP18M = MAX(OF ATRH[*]) ;
                MINMOP18M = MIN(OF ATRHBIS[*]);
                MEAN_MOP_18M = Sum(OF ATRH[*])/ C;
                NOATR18M = SUM(OF N_ATR[*]);
                NOINCATR18M = INCATR;
                NODECATR18M = DECATR;

                /*BANDERAS DE INCREMENTOS O SIENDO MOP'S ALTOS*/
                /* IF NOINCATR18M = 0 AND MAXMOP18M = 1 THEN F_INCATR18M0_MOP1 = 1; ELSE
                   F_INCATR18M0_MOP1 = 0; */
                IF NOINCATR18M = 0 AND MAXMOP18M > 1 THEN F_INCATR18M0_MOP2M = 1; ELSE
                    F_INCATR18M0_MOP2M = 0;

                MEAN_DEL_LW_18M = Sum(OF DEL_LW[*])/ C;
                MEAN_DEL_EW_18M = Sum(OF DEL_EW[*])/ C;
                MEAN_DEL_ST_18M = Sum(OF DEL_ST[*])/ C;
                MAX_DEL_LW_18M = MAX(OF DEL_LW[*]);
                MAX_DEL_EW_18M = MAX(OF DEL_EW[*]);
                MAX_DEL_ST_18M = MAX(OF DEL_ST[*]);
            END;
            IF I = 24 THEN DO;
                MAXMOP24M = MAX(OF ATRH[*]) ;
                MINMOP24M = MIN(OF ATRHBIS[*]);
                MEAN_MOP_24M = Sum(OF ATRH[*])/ C;
                NOATR24M = SUM(OF N_ATR[*]);
                NOINCATR24M = INCATR;
                NODECATR24M = DECATR;

                /*BANDERAS DE INCREMENTOS O SIENDO MOP'S ALTOS*/
                /* IF NOINCATR24M = 0 AND MAXMOP24M = 1 THEN F_INCATR24M0_MOP1 = 1; ELSE
                   F_INCATR24M0_MOP1 = 0; */
                IF NOINCATR24M = 0 AND MAXMOP24M > 1 THEN F_INCATR24M0_MOP2M = 1; ELSE
                    F_INCATR24M0_MOP2M = 0;

                MEAN_DEL_LW_24M = Sum(OF DEL_LW[*])/ C;
                MEAN_DEL_EW_24M = Sum(OF DEL_EW[*])/ C;
                MEAN_DEL_ST_24M = Sum(OF DEL_ST[*])/ C;
                MAX_DEL_LW_24M = MAX(OF DEL_LW[*]);
                MAX_DEL_EW_24M = MAX(OF DEL_EW[*]);
                MAX_DEL_ST_24M = MAX(OF DEL_ST[*]);
            END;
        END; /*CICLO*/

        IF (MISSING(MAXMOP6M) OR MISSING(MAXMOP18M)) AND NOT MISSING (MAXMOP3M) THEN DO;
            MAXMOP6M =MAXMOP3M;
            MAXMOP9M =MAXMOP3M;
            MAXMOP12M =MAXMOP3M;
            MAXMOP18M =MAXMOP3M;
            MAXMOP24M =MAXMOP3M;
        END;
        IF (MISSING(MEAN_MOP_6M) OR MISSING(MEAN_MOP_18M)) AND NOT MISSING (MEAN_MOP_3M) THEN DO;
            MEAN_MOP_6M =MEAN_MOP_3M;
            MEAN_MOP_9M =MEAN_MOP_3M;
            MEAN_MOP_12M =MEAN_MOP_3M;
            MEAN_MOP_18M =MEAN_MOP_3M;
            MEAN_MOP_24M =MEAN_MOP_3M;
        END;
        IF (MISSING(NOATR6M) OR MISSING(NOATR18M)) AND NOT MISSING (NOATR3M) THEN DO;
            NOATR6M =NOATR3M;
            NOATR9M =NOATR3M;
            NOATR12M =NOATR3M;
            NOATR18M =NOATR3M;
            NOATR24M =NOATR3M;
        END;
    END; /*NOT MISSING ITERA*/

    MAXMOPEVER = MAX(MAXMOP24M, IND_CURR_MOP, IND_HIST_MOP * 1); /*CLASIFICACION_PUNTUALIDAD_MOROSI_ANTES*/

    If TYP_CR EQ "R" or ID_CON in ("CC") THEN F_REV = 1;
    Else F_REV = 0;

    IF NM_GRNTOR IN ("CIA Q OTORGA", "CIA Q' OTORGA") AND TYP_CR = 'O' THEN F_AMX = 1; /*Fixed*/
    Else F_AMX = 0;

    IF ID_CON IN("PN") THEN F_NOM = 1;
    Else F_NOM = 0;

    IF TYP_CR = 'M' OR (TYP_CR = 'I' AND ID_CON='RE') Then F_HIPO = 1;
    Else F_HIPO = 0;

    IF (INDEX(NM_GRNTOR,'BANAMEX') > 0 AND ID_CON IN ('AU', 'LS', 'RV', 'AL'))OR
       (NM_GRNTOR = 'AUTOMOTRIZ' OR (NM_GRNTOR = 'BANCO' AND ID_CON IN ('AU', 'LS', 'RV', 'AL')))
       Then F_AUTO = 1;
    Else F_AUTO = 0;

    IF (index(NM_GRNTOR,'BANAMEX') > 0 and TYP_CR = 'R' and ID_CON ='CC') OR
       (TYP_CR = 'R' and ID_CON in ('CC', 'CL')) THEN F_TDC = 1;
    Else F_TDC = 0;

    If (TYP_CR = 'I' and index(NM_GRNTOR,'BANAMEX') > 0 and ID_CON in ('PL', 'CL', 'LR', 'SE',
        'SG', 'CS', 'US', 'RC', 'PR', 'PQ', 'ST', 'HI')) OR
       (TYP_CR = 'R' and index(NM_GRNTOR,'BANAMEX') > 0 and ID_CON in ('PL', 'LR', 'SE',
        'SG', 'CS', 'US', 'RC', 'PR', 'PQ', 'HI')) OR
       (TYP_CR = 'I' and NM_GRNTOR in ('FINANCIERA','TIENDA COMERCIAL', 'CIA Q OTORGA', "CIA Q' OTORGA")) OR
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
    IF MAX(F_REV, F_AMX, F_TDC) = 1 THEN F_Revolvente = 1; ELSE F_Revolvente = 0;

    If MAX(F_HIPO, F_AUTO) = 1 Then Secure = "Sec";
    Else If F_CREDITICIO = 1 Then Secure = "UnS";
    Else Secure = "Oth";

    IF ID_OBSVN IN ("FD" "SG" "SP" "UP" "RI") THEN MCA_FRAUDE = 1; ELSE MCA_FRAUDE =0;
    IF ID_OBSVN IN ("CP" "CV" "FP" "FR" "IR" "LC" "MD" "NV" "PC" "PD" "PS" "RV" "VR" "RN"
        "IM") THEN MCA_CVEMORA = 1; ELSE MCA_CVEMORA =0;
    IF ID_OBSVN IN ("CL" "CO" "LG" "LO" "RA") THEN MCA_MUDDY = 1; ELSE MCA_MUDDY =0;

    IF SUM(MCA_FRAUDE, MCA_CVEMORA, MCA_MUDDY) GT 0 THEN MCA_DIRTY = 1; ELSE MCA_DIRTY =0;

    *EXCEPTO CERRADO POR CONSUMIDOR;
    IF ID_OBSVN NOT IN ("CC" "") THEN MCA_OBSERV = 1; ELSE MCA_OBSERV =0;

    IF INDEX(NM_GRNTOR,"BANAMEX")>0 THEN F_BANAMEX = 1;
    ELSE F_BANAMEX = 0;

    CTradeSec = Cat("S", Secure, "Bmx", F_BANAMEX);
    CTradeAmo = Cat("Amo", F_AMORTIZABLE, "Bmx", F_BANAMEX);
    CTradeCre = Cat("Cre", F_CREDITICIO, "Bmx", F_BANAMEX);
    CTradeHip = Cat("Hip", F_HIPO, "Bmx", F_BANAMEX);
    CTradePer = Cat("Per", F_PER, "Bmx", F_BANAMEX);
    CTradeRev = Cat("Rev", F_REV, "Bmx", F_BANAMEX);
    CTradeRev2 = Cat("Rv2", F_Revolvente, "Bmx", F_BANAMEX);
    CTradeSer = Cat("Ser", F_SERVICIOS, "Bmx", F_BANAMEX);

    DROP I ATRH: N_ATR: DEL_LW: DEL_EW:
        INCATRMOP1 MOP1: MOP_POB
        ID_GRNTOR
        _MOP_Chr_ ID_BUR IND_CNTL_GRP NO_ACCT TYP_ID BSUNIT ID_CCY ID_ACCT
        /*ID_REF ID_SEQ*/ ID_RGST_SEQ IND_RESP NO_PYMTS IND_WRST_MOP_24_MTH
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
