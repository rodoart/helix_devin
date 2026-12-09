/*--------------------------------------------------------------
    CONFIGURACIÓN INICIAL Y LIBRERÍAS
--------------------------------------------------------------*/

LIBNAME RFT '/users3/risk/rkcards/cards_s/RFT';

* Teradata;
%LET USR = xxxx;
%LET PSW = xxxx;

LIBNAME CI_NS TERADATA SERVER=EDMMEXP
DATABASE=P_MX_CB_EDM_V_C
USER=&USR. PASSWORD=&PSW.;

LIBNAME CI_S TERADATA SERVER=EDMMEXP
DATABASE=P_MX_CB_EDM_V_I
USER=&USR. PASSWORD=&PSW.;
