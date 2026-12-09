/*--------------------------------------------------------------------------------

int_ibc_cr_pyme_txn_d.sas7bdat

--------------------------------------------------------------------------------*/
%LET LAMBDA = 0.05;


DATA IBC_CR_PREP;
SET INT_IBC_CR_PYME_TXN_D(RENAME=(HIST = PYMTS_HIST));

* Fechas;
FORMAT DT_APERT DDMMYY10.;
FORMAT DT_CIERRE DDMMYY10.;
FORMAT DT_RPT DDMMYY10.;
FORMAT IQ_DATE DDMMYY10.;


IQ_DATE = MIS_DATE;                         * Fecha de consulta;
DT_APERT = INPUT(CAT(DT_OPEN), ddmmyy8.);   * Fecha de apertura de la cuenta / crédito;
DT_CIERRE = INPUT(DT_CLO, ddmmyy8.);        * Fecha de cierre o liquidación;
DT_RPT = INTNX('MONTH', INPUT(DT_UPD, yymmn6.), 0, 'BEGINNING'); * Último periodo actualizado;


IF MISSING(DT_CIERRE) THEN ABIERTA = 1; ELSE ABIERTA = 0;
MESES_APERT = INTCK('MONTH',DT_APERT, IQ_DATE, 'C');
MESES_REPORTE= INTCK('MONTH', DT_RPT, IQ_DATE);

IF 0 < MESES_APERT <= 12 THEN ID_ABIERTAS_12M = 1; ELSE ID_ABIERTAS_12M = 0;
IF 0 < MESES_APERT <= 18 THEN ID_ABIERTAS_18M = 1; ELSE ID_ABIERTAS_18M = 0;

* Saldos;
SALDO_TOTAL = SUM(CURR, DAYS_29, DAYS_59, DAYS_89, DAYS_119, DAYS_179, MORE_180_DAYS);
SALDO_VEN = SUM(DAYS_29, DAYS_59, DAYS_89, DAYS_119, DAYS_179, MORE_180_DAYS);

* Plazo de crédito;
IF TERM > 365 THEN FLAG_LP = 1; ELSE FLAG_LP = 0;

* Otorgante;
FORMAT OTORGANTE $15.;
IF GRNTOR_TYP IN ('BANAMEX') THEN OTORGANTE = 'BNX';
IF GRNTOR_TYP IN ('BANCO', 'SIC TUM Banco', 'SIC CC Banco', 'SIC CC BANCO') THEN OTORGANTE =
'BCO';
IF GRNTOR_TYP IN ('SIC CC Financiera', 'SIC CC Microfinanciera', 'OTRAS FINANCIERAS',
                  'SIC TUM Financiera', 'SIC CC OTRAS FINANCIERAS') THEN OTORGANTE = 'FINAN';

*----- Tipo de crédito -----;
* créditos revolventes;
IF CR_TYP IN (6280,1380,2303,6105,6250) THEN CRED_REVOL = 1;

* créditos simples;
IF CR_TYP IN (1300,1303,1304,1305,1308,1317,1320,1321,1322,1323,1324,1350,3231,6260,6270) THEN
CRED_SIMP = 1;

* Histórico de pagos ;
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

IF NOT MISSING(HIST_PAGOS_BANAMEX) AND NOT MISSING(HIST_PAGOS_BANAMEX) THEN DO;
    DO I = 1 TO DIM(HIST);
        HIST[I] = SUBSTR(HIST_PAGOS_BANAMEX,I,1);
        IF HIST[I] IN("0") THEN DO;
            ATRH[I] = 0;
        END;
        ELSE IF HIST[I] IN("M" "-" "" "D" "X" "U") THEN DO;
            ATRH[I] = .;
        END;
        ELSE DO;
            ATRH[I] = INPUT(HIST[I],8.) ;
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

        IF I = 3 THEN DO;
            MAXMOP3M = MAX(OF ATRH[*]);
            NOATR3M = SUM(OF N_ATR[*]);
        END;
        IF I = 6 THEN DO;
            MAXMOP6M = MAX(OF ATRH[*]);
            NOATR6M = SUM(OF N_ATR[*]);
        END;
        IF I = 9 THEN DO;
            MAXMOP9M = MAX(OF ATRH[*]);
        END;
        IF I = 12 THEN DO;
            MAXMOP12M = MAX(OF ATRH[*]);
        END;
        IF I = 18 THEN DO;
            MAXMOP18M = MAX(OF ATRH[*]) ;
            NOATR18M = SUM(OF N_ATR[*]);
        END;
    END;
    IF (MISSING(MAXMOP6M) OR MISSING(MAXMOP18M)) AND NOT MISSING (MAXMOP3M) THEN DO;
        MAXMOP6M =MAXMOP3M;
        MAXMOP9M =MAXMOP3M;
        MAXMOP12M =MAXMOP3M;
    END;
    IF (MISSING(NOATR6M) OR MISSING(NOATR18M)) AND NOT MISSING (NOATR3M) THEN DO;
        NOATR6M = NOATR3M;
    END;

END; /*NOT MISSING ITERA*/

RUN;
