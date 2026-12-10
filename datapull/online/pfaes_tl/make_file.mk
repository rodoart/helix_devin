.PHONY: data_pull segmentation build_archs modelling_inputs model_scoring ensamble_processtable

#all: data_pull segmentation build_archs modelling_inputs model_scoring
all: data_pull segmentation build_archs
#all: segmentation build_archs
#all: build_archs

#OTV3 202207
# BOOKS 202405
#1Q_2024 202401
#WAIVER 202211
#target digital blindspots 202409
#oct22 a dic22 + s1 2023 -- politica 202410
#jan24 a nov 24 ttd 202411
#jan23 a may23 - 202301 otv4 new sample
#dic24 a jun25 -- 1s 2025 :: 202507
#dic24 a jun25 -- 1s 2025 :: 202508  --> PRUEBA CON FUNCION DE QUITAR NULOS
#dic24 a jun25 -- 1s 2025 :: 202509  --> 1k casos Omar
#octubre 2025 -- sample omar :: 202510
#octubre 2025 -- sample omar :: 202511 -- fue la prueba quitando nulos en el payment vector

data_pull:
	/usr/bin/spark2-submit --queue root.analyst2 /data/1/gcdism/helix/PYME/code/datapull/pfaes_tl_mrp/data_pull/0_intl_collect.py --year 202609 --pathConfig "/data/1/gcdism/helix/PYME/code/datapull/pfaes_tl_mrp/"
	/usr/bin/spark2-submit --queue root.analyst2 /data/1/gcdism/helix/PYME/code/datapull/pfaes_tl_mrp/data_pull/1_intl_main_script_appLevel.py --year 202609 --pathConfig "/data/1/gcdism/helix/PYME/code/datapull/pfaes_tl_mrp/"
	/usr/bin/spark2-submit --queue root.analyst2 /data/1/gcdism/helix/PYME/code/datapull/pfaes_tl_mrp/data_pull/2_intl_aggregate_appLevel.py --year 202609 --pathConfig "/data/1/gcdism/helix/PYME/code/datapull/pfaes_tl_mrp/"

segmentation:
	/usr/bin/spark2-submit --queue root.analyst2 /data/1/gcdism/helix/PYME/code/datapull/pfaes_tl_mrp/pivots/arq_segments.py --year 202609 --pathConfig "/data/1/gcdism/helix/PYME/code/datapull/pfaes_tl_mrp/"

build_archs:
	/usr/bin/spark2-submit --queue root.analyst2 /data/1/gcdism/helix/PYME/code/datapull/pfaes_tl_mrp/arch_data/main_script_appid_arch.py --year 202609 --pathConfig "/data/1/gcdism/helix/PYME/code/datapull/pfaes_tl_mrp/"

#modelling_inputs:
#	/usr/bin/spark2-submit --queue root.cognitive /data/1/gcgaacqmxpysp/sa10845/duplicates/datapull/modelling/main_select_vars.py --year 202509 --pathConfig "/data/1/gcgaacqmxpysp/sa10845/duplicates/datapull/"

#model_scoring:
#	/usr/bin/spark2-submit --queue root.cognitive /data/1/gcgaacqmxpysp/sa10845/duplicates/datapull/modelling/main_score.py --year 202509 --pathConfig "/data/1/gcgaacqmxpysp/sa10845/duplicates/datapull/"
