proc import
datafile='/users3/risk/score/RDM_M/cat_tipo_cambio_banxico.xlsx'
out=tipo_cambio_usd
dbms=xlsx
replace;
sheet="USD";
run;

proc import
datafile='/users3/risk/score/RDM_M/cat_tipo_cambio_banxico.xlsx'
out=tipo_cambio_udi
dbms=xlsx
replace;
sheet="UDI";
run;

proc sql;
create table tipo_cambio_usd_mes as
select
intnx("month",fecha,0,"B") format=yymmdd10. as mes_actualizacion,
round(mean(tipo_usd),0.00001) as tipo_usd
from tipo_cambio_usd
where tipo_usd not in (.)
group by intnx("month",fecha,0,"B")
order by 1;
quit;

proc sql;
create table tipo_cambio_udi_mes as select
intnx("month",fecha,0,"B") format=yymmdd10. as mes_actualizacion,
round(mean(tipo_udi),0.00001) as tipo_udi
from tipo_cambio_udi
where tipo_udi not in (.)
group by intnx("month",fecha,0,"B")
order by 1;
quit;
