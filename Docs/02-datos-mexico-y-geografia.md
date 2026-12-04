# 2. Datos mexicanos y contexto geográfico

## Propósito

Construir un marco territorial y económico sintético que haga variar las características de clientes y actividad financiera según el contexto de México.

## Fuentes y preparación descritas

Los scripts hacen referencia a insumos de INEGI, incluyendo información censal de población y vivienda, geometrías y datos del Censo Económico/DENUE. Los archivos de entrada se esperan en rutas externas como `/home/rstudio/data/raw/`; los datos no se incluyen en este documento ni se inspeccionaron por tamaño.

- `scripts/r_scripts/Format_carto.R` armoniza geometrías, recorta polígonos de localidades rurales y cruza atributos censales.
- `scripts/r_scripts/MAestro de cuentas.R` genera puntos de vivienda, hogares y personas potenciales, asignando identificadores jerárquicos.
- `src/r_procs/Reconstruccion CENSO-DENUE.R` reconstruye totales por jerarquía geográfica y SCIAN, y distribuye variables económicas entre establecimientos.
- `scripts/r_scripts/04 - Delta-Lake de personas y viviendas.R` convierte conjuntos Parquet por entidad en datasets particionados.

## Indicadores espaciales

La documentación y el código R describen agregaciones por celdas H3, con indicadores como masa salarial, población ocupada/flotante, entropía sectorial, vulnerabilidad al efectivo, fricción económica, mezcla de usos, zombificación y resiliencia. Esos índices son variables derivadas de la simulación; no deben interpretarse automáticamente como estadísticas oficiales de INEGI.

`README.qmd` incluye cálculos espaciales y mapas de ejemplo. Parte de su código está marcado como no ejecutable (`eval: false`) y depende de archivos procesados que no están versionados en el árbol revisado.

## Productos de salida esperados

- Parquet/GPKG procesados por entidad.
- Datasets de personas y viviendas particionados por clave territorial.
- Tablas económicas por resolución H3 y productos cartográficos para análisis.

## Riesgos de reproducibilidad

Hay rutas absolutas de Windows y Linux en distintos scripts, y rutas esperadas que dependen de datos externos. Antes de ejecutar, deben configurarse directorios de entrada/salida, códigos de entidad, CRS y versiones de los insumos. Conviene documentar procedencia, fecha, licencia y checksum de cada fuente.
