# =====================================================================
# FASE I: CONFIGURACIÓN INICIAL DEL ENTORNO
# =====================================================================
# MICRO: Carga de librerías necesarias para el manejo de datos,
# procesamiento de texto, álgebra lineal, grafos y clustering espacial.


PAQUETES  <- c( "data.table", "parallel", "stringi", "tokenizers", "text2vec", "textreuse",
               "uwot", "irlba", "igraph", "RcppHNSW", "dbscan", "arrow")
#install.packages(PAQUETES)

library(data.table)
library(parallel)
library(stringi)
library(tokenizers)
library(text2vec)
library(textreuse)
library(uwot)
library(irlba)
library(igraph)
library(RcppHNSW)
library(dbscan)
library(arrow) # [AÑADIDO] Para interoperabilidad con Python vía Parquet

# MICRO: Configuración de los núcleos lógicos (multihilo) para maximizar
# la velocidad de ejecución de las operaciones de data.table.
getDTthreads()
setDTthreads(threads = 8)

# MICRO: Definición del directorio de trabajo principal del proyecto.
WD.PATH <- "/home/rstudio/data/raw/CENSOECO/2024"

# =====================================================================
# FASE II: INGESTA Y CONSOLIDACIÓN DE DATOS (DENUE)
# =====================================================================
# MICRO: Escaneo de todos los archivos CSV en el subdirectorio de datos DENUE.
Files <- list.files("/home/rstudio/data/raw/denue", pattern = ".csv", recursive = T, full.names = T)
Files <- Files[grepl("conjunto_de_datos/", Files)]
DENUE <- data.table(NULL)

# MICRO: Bucle iterativo para leer cada CSV, extraer el año del nombre del archivo
# y consolidar todo en un único data.table masivo.
for (file in Files){
  denue <- as.data.table(read.csv(file, encoding = "UTF-8"))
  denue[, AÑO := as.numeric(substr(file, 13, 16))]
  DENUE <- rbind(DENUE, denue)
}

# =====================================================================
# FASE III: ESTANDARIZACIÓN BÁSICA Y LIMPIEZA
# =====================================================================
# MICRO: Identificación de columnas de texto y aplicación de limpieza
# (forzar codificación UTF-8 y eliminar espacios en blanco residuales).
cols_char <- names(DENUE)[sapply(DENUE, is.character)]
DENUE[, (cols_char) := lapply(.SD, function(x) {
  x <- iconv(x, from = "UTF-8", to = "UTF-8", sub = "")
  return(trimws(x))
}), .SDcols = cols_char]

# MICRO: Cálculo del total de unidades económicas agrupadas por entidad, municipio y actividad.
DENUE[, UNI_ECO := .N, by = .(cve_ent, cve_mun, codigo_act)]
DENUE[, UNI_ECO := .N, by = .(cve_ent, cve_mun, codigo_act)]

# MICRO: Extracción del sector económico a 2 dígitos.
DENUE[, sector := substr(codigo_act,1,2)]

# =====================================================================
# FASE IV: ACONDICIONAMIENTO METODOLÓGICO Y FILTROS DE EXCLUSIÓN
# =====================================================================
# MICRO: Definición de vectores con códigos SCIAN de entidades que el
# Censo Económico excluye por metodología.
Infra_Automatizada     <- c("522990", "522490", "469111")
Institucional_Fuera_CE <- c("813210", "813230", "623222", "813930", "813940")
Transporte_Fuera_CE    <- c("485210", "485311")

# MICRO: Extracción de variables temporales para calcular la antigüedad exacta.
DENUE[, `:=`( edad_anios = 2026.5 - as.integer(substr(fecha_alta, 1, 4)), sec_2d = substr(codigo_act, 1, 2) )]
DENUE[, anio := as.integer(substr(fecha_alta, 1, 4))]
DENUE[, mes := as.integer(substr(fecha_alta, 6, 7))]
DENUE[, edad_anios := (2026+ 6/12) - (as.numeric(anio) + (as.numeric(mes) - 1)/ 12)]

# MICRO: Limpieza de columnas temporales intermedias.
DENUE[, c("anio", "mes") := NULL]

# =====================================================================
# FASE V: PERFILAMIENTO ECONÓMICO (VECTORES ESTRATÉGICOS)
# =====================================================================
Atomizados <- c("461110", "461121", "461140", "461160", "463211", "465912", "467111", "722513", "722514", "722519", "811111", "811112", "811410", "812110", "812310")
Anclas1 <- c("51 a 100 personas", "101 a 250 personas", "251 y ms personas")
Anclas2 <- c("21", "22", "48", "49", "52", "54", "55")
Industria_Pesada <- c("21", "113", "22", "488210", "562211", "562112", "324", "3251", "3253", "3261", "327310", "3274", "331", "332810", "3331")
Comercio_Alta_Gama <- c("52", "54", "55", "531", "462111", "462112", "464110", "465111", "466111", "721", "722511", "713940", "622110")

# =====================================================================
# FASE VI: ESTIMACIÓN DE FUERZA LABORAL
# =====================================================================
DENUE[, `:=`(
  empleados_base = fcase(
    codigo_act %in% Infra_Automatizada, 0,
    per_ocu %in% c("0 a 5 personas") & codigo_act %in% Atomizados, 1,
    default = NA_real_
  )
)]

DENUE[, ID_ESTRATO := ifelse(per_ocu %in% c("0 a 5 personas", "6 a 10 personas"), 1,
                             ifelse(per_ocu %in% c("11 a 30 personas", "31 a 50 personas"), 2,
                                    ifelse(per_ocu %in% c("51 a 100 personas", "101 a 250 personas"), 3,
                                           ifelse(per_ocu %in% c("251 y ms personas"), 4, per_ocu))))]

DENUE[, perocu_est := (per_ocu == "0 a 5 personas")*(0+5)/2 + (per_ocu == "6 a 10 personas")*(10+5)/2 +
        (per_ocu == "11 a 30 personas")*(10+30)/2 + (per_ocu == "31 a 50 personas")*(30+50)/2 +
        (per_ocu == "51 a 100 personas")*(50+100)/2 + (per_ocu == "101 a 250 personas")*(100+250)/2 +
        (per_ocu == "251 y ms personas")*(250+500)/2]

DENUE[, perocu_est := ifelse(is.na(empleados_base), perocu_est, empleados_base)]
DENUE[, F_p := fcase(  ID_ESTRATO == 1, 1.0,  ID_ESTRATO == 2, 1.5,  ID_ESTRATO == 3, 2.5,  ID_ESTRATO == 4, 4.5,  default = 1.0)]


# =====================================================================
# FASE VII: INGENIERÍA DE CARACTERÍSTICAS ESPACIALES (MUNDO GRAFO)
# =====================================================================
edges <- rbind(
  DENUE[!is.na(nom_vial) & !is.na(nom_v_e_1), .(from = nom_vial, to = nom_v_e_1)],
  DENUE[!is.na(nom_vial) & !is.na(nom_v_e_2), .(from = nom_vial, to = nom_v_e_2)],
  DENUE[!is.na(nom_vial) & !is.na(nom_v_e_3), .(from = nom_vial, to = nom_v_e_3)]
)

edges_weighted <- edges[from != "" & to != "", .(weight = .N), by = .(from, to)]
g <- graph_from_data_frame(edges_weighted, directed = FALSE)

A <- as_adjacency_matrix(g, attr = "weight")
svd_res <- irlba(A, nv = 12)
street_vectors <- as.data.table(svd_res$v)
setnames(street_vectors, paste0("v_graph", 1:12))
street_vectors[, nom_vial := V(g)$name]

# =====================================================================
# FASE VIII: INGENIERÍA DE CARACTERÍSTICAS LÉXICAS (TEXTO LIBRE)
# =====================================================================
DENUE[, text_pool := paste(nombre_act, nom_estab)]
it_text <- itoken(DENUE$text_pool, tokenizer = tokenizers::tokenize_words)

h_vec <- hash_vectorizer(hash_size = 2^14)
dtm_text <- create_dtm(it_text, h_vec)

set.seed(42)
R_text <- matrix(rnorm(ncol(dtm_text) * 12), ncol = 12)
text_proyectado <- as.matrix(dtm_text %*% R_text)
text_proyectado <- as.data.table(text_proyectado)
setnames(text_proyectado, paste0("v_text", 1:12))

# =====================================================================
# FASE IX: CONSTRUCCIÓN DE LA MATRIZ HÍBRIDA MULTIDIMENSIONAL
# =====================================================================
DENUE[, temp_id := .I]
DENUE <- merge(DENUE, street_vectors, by = "nom_vial", all.x = TRUE)
setorder(DENUE, temp_id)
DENUE <- cbind(DENUE, text_proyectado)

v_graph_cols <- paste0("v_graph", 1:12)
v_text_cols <- paste0("v_text", 1:12)
for (j in c(v_graph_cols, v_text_cols)) set(DENUE, which(is.na(DENUE[[j]])), j, 0)

eps_metros <- 1332
friccion_metros <- 150
MTRS_PER_DEG <- 111000
eps_val <- eps_metros / MTRS_PER_DEG

matriz_txt_raw <- as.matrix(DENUE[, ..v_text_cols])
K_dimensiones <- ncol(matriz_txt_raw)

matriz_txt_scaled <- scale(matriz_txt_raw)
D_text_max <- max(dist(matriz_txt_scaled[sample(1:nrow(matriz_txt_scaled), 1000), ]))

lambda <- friccion_metros / (MTRS_PER_DEG * D_text_max)
lambda_compensado <- lambda / sqrt(K_dimensiones)

matriz_hibrida <- cbind(
  DENUE$latitud,
  DENUE$longitud,
  scale(as.matrix(DENUE[, ..v_graph_cols]) * (6/8) + matriz_txt_scaled * (2/8)) * lambda_compensado
)

DENUE[,':='( v_graph1 = NULL, v_graph2 = NULL, v_graph3 = NULL, v_graph4 = NULL, v_graph5 = NULL, v_graph6 = NULL,
                   v_graph7 = NULL, v_graph8 = NULL, v_graph9 = NULL, v_graph10 = NULL, v_graph11 = NULL, v_graph12 = NULL,
                   v_text1 = NULL, v_text2 = NULL, v_text3 = NULL, v_text4 = NULL, v_text5 = NULL, v_text6 = NULL, v_text7 = NULL,
                   v_text8 = NULL, v_text9 = NULL, v_text10 = NULL, v_text11 = NULL, v_text12 = NULL,  AÑO = NULL, text_pool = NULL)]

matriz_hibrida <- matrix(as.numeric(matriz_hibrida), ncol = ncol(matriz_hibrida))

write.csv(matriz_hibrida, file="/home/rstudio/data/processed/MatrizHibrida.csv", row.names=FALSE)
rm(edges)
rm(matriz_hibrida)
rm(text_proyectado)






#_______________________________________________________________________
########################################################################
#   Aqu? ejecutamos el script de python para ejecutar HDBSCAN en python
########################################################################

library(data.table)
library(arrow)

DENUE <- as.data.table(read_parquet("/home/rstudio/data/processed/DENUE.parquet"))
Clusters   <- as.data.table(read_parquet("/home/rstudio/data/processed/Matriz_hdbscan.parquet"))

DENUE$ID_Micro_Nodos   <- Clusters$micro_cluster_id
DENUE$ID_Macro_Nodos   <- Clusters$macro_cluster_id


DENUE[, N_Micro := .N, by = ID_Micro_Nodos]
DENUE[, N_Macro := .N, by = ID_Macro_Nodos]

DENUE[, `:=`(
  en_micro = (ID_Micro_Nodos > 0 & N_Micro >= 5),
  en_macro = (ID_Macro_Nodos > 0 & N_Macro >= 50) # Umbral mayor para macro
)]

DENUE[, `:=`(
  categoria_desarrollo = {
    es_pasivo    <- (sector == "93" | sec_2d == "93" | codigo_act %in% c(Institucional_Fuera_CE, Infra_Automatizada))
    es_pesada    <- (sector %in% Industria_Pesada | substr(codigo_act, 1, 3) %in% Industria_Pesada)
    es_alta_gama <- (sector %in% Comercio_Alta_Gama | codigo_act %in% Comercio_Alta_Gama)
    es_ancla     <- (per_ocu %in% Anclas1 | sector %in% Anclas2)

  fcase(
    es_pasivo, "Institucional o Pasivo (Fuera de Censo)",
    es_pesada, "Industria Contaminante/Materias Primas",
    
    # Aquí integra la jerarquía:
    en_micro & en_macro & es_ancla & !es_alta_gama, "Nodo de Desarrollo Denso",
    en_micro & es_alta_gama, "Zona Comercial Integrada",
    en_micro & !es_ancla & !es_alta_gama, "Zona de Servicios Básicos",
    en_micro & !en_macro & (es_ancla | es_alta_gama), "Hub Local Estratégico",
    !en_micro & !en_macro & (es_ancla | es_alta_gama), "Ancla Estratégica Aislada",
    default = "Economía Atómica/Ruido"
  )})]
DENUE[, `:=`(  en_micro = NULL,  en_macro = NULL)]


DENUE[, prob_zombi := {
  base_risk = fcase(
    sec_2d %in% c("43", "46"), 0.15,
    sec_2d %in% c("31", "32", "33"), 0.10,
    sec_2d %in% as.character(54:81), 0.12,
    default = 0.20
  )
  
  peak_risk = fcase(
    sec_2d %in% c("43", "46"), 0.73,
    sec_2d %in% c("31", "32", "33"), 0.65,
    sec_2d %in% as.character(54:81), 0.68,
    default = 0.50
  )
  
  fcase(
    codigo_act %in% Infra_Automatizada, 0.01,
    # Agrega las nuevas categorías resilientes aquí:
    categoria_desarrollo %in% c( "Ancla Estratégica Aislada", "Nodo de Desarrollo Denso", "Institucional o Pasivo (Fuera de Censo)",
                                 "Industria Contaminante/Materias Primas", "Hub Local Estratégico" ), 0.05,
    edad_anios > 5, base_risk,
    edad_anios <= 5, base_risk + (peak_risk - base_risk) * ((edad_anios / 5)^0.7)
  )  
}]

# 1. Multiplicador Espacial (Importancia de la ubicación y rol)
DENUE[, W_spatial := fcase(
  categoria_desarrollo == "Nodo de Desarrollo Denso", 1.3,
  categoria_desarrollo %in% c("Ancla Estratégica Aislada", "Hub Local Estratégico"), 1.2,
  default = 1.0
)]

DENUE[, W_sector := fcase(
  # POTENCIADOS (1.5x): Industria, Tech, Servicios Profesionales, Educación y Salud
  # Son los sectores con mayor efecto multiplicador y valor agregado
  sector %in% c("31", "32", "33", "51", "54", "61", "62"), 1.5,
  
  # ATENUADOS (0.5x): Comercio, Finanzas, Servicios de Apoyo, Entretenimiento, Comida/Alojamiento
  # Son sectores de alta densidad, alta rotación y alto "ruido" estadístico en CDMX
  sector %in% c("43", "46", "52", "56", "71", "72"), 0.5,
  
  # DEFAULT (1.0x): Construcción, Agricultura, Minería, Servicios Públicos, etc.
  default = 1.0
)]

# 3. Combinación (Peso final)
DENUE[, W_c := W_spatial * W_sector]
DENUE[, c("W_spatial", "W_sector") := NULL]
DENUE[, raw_score := (perocu_est ^ 0.8) * F_p * W_c * (1 - prob_zombi)]
write_parquet(DENUE, "/home/rstudio/data/processed/DENUE.parquet")
rm(Clusters)






# =====================================================================
# FASE XIII: INGESTA Y PREPARACIÓN DEL CENSO ECONÓMICO (CE)
# =====================================================================
#DENUE  <- read_parquet("/home/rstudio/data/processed/DENUE.parquet")

# MICRO: Bloque de procesamiento inicial crudo del CE (omitido en ejecución normal con 'next').
if(FALSE){}else{
  
  Files    <- list.files(WD.PATH, pattern = ".csv", recursive = T, full.names = T)
  Files    <- Files[grepl("conjunto_de_datos/", Files)]
  file     <- Files[1]
  
  CE_INEGI <- data.table(NULL)
  
  for (file in Files){
    CE_EST    <- as.data.table(read.csv(file))
    CE_EST[, AÑO := (substr(file, nchar(file)-10, nchar(file)))]
    CE_INEGI  <- rbind(CE_INEGI, CE_EST)
  }
  CE_INEGI[, E04 := trimws(E04)]
  CE_INEGI[, SECTOR := trimws(SECTOR)]
  CE_INEGI[, CODIGO := trimws(CODIGO)]
  
  write_parquet(CE_INEGI, "/home/rstudio/data/processed/TAB_CE_INEGI.parquet")
}

# MICRO: Carga del dataset pre-procesado del Censo Económico.
CE_INEGI    <- as.data.table(read_parquet("/home/rstudio/data/processed/TAB_CE_INEGI.parquet"))

CE_INEGI[, CODIGO  := ifelse(CODIGO == "TOTAL DE SECTOR", "", CODIGO)]
CE_INEGI[, IDGROUP := 2*nchar(CODIGO)+!is.na(ID_ESTRATO) ]
CE_INEGI[, SECTOR  := ifelse(SECTOR == "", NA, SECTOR)]
CE_INEGI[, CODIGO  := ifelse(CODIGO == "", NA, CODIGO)]

CE_INEGI  <- CE_INEGI[order(E03,E04,SECTOR,SUBSECTOR,RAMA, SUBRAMA, CLASE, ID_ESTRATO, na.last=F)]

# =====================================================================
# FASE XIV: RECONSTRUCCIÓN JERÁRQUICA DEL CENSO ECONÓMICO
# =====================================================================
jerarquia <- c("E03", "E04", "SECTOR", "SUBSECTOR", "RAMA", "SUBRAMA", "CLASE", "ID_ESTRATO")

vars_totals <- c("UE",    "H001A", "H000A", "H010A", "H020A", "I000A", "J000A", "K000A", "M000A", "A111A", "A121A", "A131A",
                 "A211A", "A221A", "P000C", "Q000A", "Q000B", "A700A", "A800A", "Q000C", "Q000D", "P000A", "P000B", "O010A",
                 "O020A", "M700A", "P030C", "A511A", "M020A", "M050A", "M091A", "H001B", "H001C", "H001D", "H000B", "H000C",
                 "H000D", "H010B", "H010C", "H010D", "H101A", "H101B", "H101C", "H101D", "H203A", "H203B", "H203C", "H203D",
                 "H020B", "H020C", "H020D", "I000B", "I000C", "I000D", "I100A", "I100B", "I100C", "I100D", "I200A", "I200B",
                 "I200C", "I200D", "J010A", "J203A", "J300A", "J400A", "J500A", "J600A", "K010A", "K020A", "K030A", "K311A",
                 "K042A", "K412A", "K050A", "K610A", "K620A", "K060A", "K070A", "K810A", "K820A", "K910A", "K950A", "K096A",
                 "K976A", "K090A", "M010A", "M030A", "M090A", "P100A", "P100B", "P030A", "P030B", "Q010A", "Q020A", "Q030A",
                 "Q400A", "Q900A")

eval(parse(text = paste("CE_INEGI[, hierar := paste(", paste(paste("(is.na(", jerarquia, "))*1"), collapse=", "),", sep='')]")))
CE_INEGI[, nivel := strtoi(hierar, base =2)]
CE_INEGI[, level := as.integer(as.factor(nivel))-1]
CE_INEGI[, ':='(nivel = NULL, hierar = NULL, IDGROUP = NULL)]
CE_INEGI <- CE_INEGI[order(level)]

CE_INEGI[, ':='(cve_ent = E03, cve_mun = E04)]
CE_INEGI[, ':='(E03 = NULL, E04 = NULL)]

CE_INEGI[, KEYTOT := as.character((!is.na(cve_ent))*1)]
CE_INEGI[, KEYTOT := paste(KEYTOT, as.character((!is.na(cve_mun))*1), sep="")]
CE_INEGI[, KEYTOT := paste(KEYTOT, as.character((!is.na(SECTOR))*1), sep="")]
CE_INEGI[, KEYTOT := paste(KEYTOT, as.character((!is.na(SUBSECTOR))*1), sep="")]
CE_INEGI[, KEYTOT := paste(KEYTOT, as.character((!is.na(RAMA))*1), sep="")]
CE_INEGI[, KEYTOT := paste(KEYTOT, as.character((!is.na(SUBRAMA))*1), sep="")]
CE_INEGI[, KEYTOT := paste(KEYTOT, as.character((!is.na(CLASE))*1), sep="")]
CE_INEGI[, KEYTOT := paste(KEYTOT, as.character((!is.na(ID_ESTRATO))*1), sep="")]

columnas_inicio <- c( "KEYTOT", "cve_ent", "cve_mun")
setcolorder(CE_INEGI, c(columnas_inicio, setdiff(names(CE_INEGI), columnas_inicio)))



# =====================================================================
# FASE XV: AGREGACIÓN DE UNIDADES Y CRUCE DENUE vs CENSO ECONÓMICO
# =====================================================================
CE_INEGI[, UE_99 := sum((ID_ESTRATO=="99")*UE), by = .(KEYTOT, cve_ent, cve_mun, CODIGO)]

DENUE[, UExSCIAN := .N, by = .(cve_ent, cve_mun, codigo_act)]
CE_INEGI[, codigo_act := as.character(CODIGO)]
DENUE[, codigo_act := as.character(codigo_act)]

CE_INEGI[,':='(cve_ent = as.character(cve_ent ))]
DENUE[,':='(cve_ent = as.character(cve_ent ))]

totalCE      <- CE_INEGI[KEYTOT == "11111111", ][, .(cve_ent, cve_mun, codigo_act, ID_ESTRATO, UE)]
totalCE      <-
  totalCE[,.( UECE = sum(UE),
              UE01 = sum((ID_ESTRATO == "1" )*UE), UE02 = sum((ID_ESTRATO == "2" )*UE),
              UE03 = sum((ID_ESTRATO == "3" )*UE), UE04 = sum((ID_ESTRATO == "4" )*UE),
              UE99 = sum((ID_ESTRATO == "99" )*UE) ), by = .(cve_ent, cve_mun, codigo_act)]

totales  <- DENUE[, .( UEDEN = .N, UED1 = sum((ID_ESTRATO == "1")), UED2 = sum((ID_ESTRATO == "2" )), UED3 = sum((ID_ESTRATO == "3")),
                       UED4 = sum((ID_ESTRATO == "4"))), by = .(cve_ent, cve_mun, codigo_act)]
totales[, ':='(cve_mun = as.character(cve_mun))]
totalCE[, ':='(cve_mun = as.character(cve_mun))]

TOTAL    <- merge(totales, totalCE, by = c("cve_ent", "cve_mun", "codigo_act"), all=T)

TOTAL[ , ':='( UECE  = ifelse(is.na(UECE ), 0, UECE ), UE01  = ifelse(is.na(UE01 ), 0, UE01 ),
               UE02  = ifelse(is.na(UE02 ), 0, UE02 ), UE03  = ifelse(is.na(UE03 ), 0, UE03 ),
               UE04  = ifelse(is.na(UE04 ), 0, UE04 ), UE99  = ifelse(is.na(UE99 ), 0, UE99),
               UEDEN = ifelse(is.na(UEDEN), 0, UEDEN), UED1  = ifelse(is.na(UED1 ), 0, UED1 ),
               UED2  = ifelse(is.na(UED2 ), 0, UED2 ), UED3  = ifelse(is.na(UED3 ), 0, UED3 ),
               UED4  = ifelse(is.na(UED4 ), 0, UED4 ) )]

# =====================================================================
# FASE XVI: AJUSTE DE FIDELIDAD, DIAGNÓSTICO Y REDISTRIBUCIÓN (IMPUTACIÓN)
# =====================================================================
TOTAL[, NESTDE :=  (UED1>0)+(UED2>0)+(UED3>0)+(UED4>0)]
TOTAL[, NESTCE :=  (UE01>0)+(UE02>0)+(UE03>0)+(UE04>0)+(UE99>0)]

TOTAL[, CATEGORIA := ifelse(UEDEN == 0, "beibis", ifelse(UECE == 0, "zoombeee",
                                                         ifelse(NESTCE == 1 & NESTDE == 1,"peligro", "")))]

TOTAL[, CATEGORIA := ifelse(CATEGORIA == "peligro",
                            ifelse(UED1>0 | UE01 >0, "peligro1",
                                   ifelse(UED2>0 | UE02 >0, "peligro2",
                                          ifelse(UED3>0 | UE03 >0, "peligro3",
                                                 ifelse(UED4>0 | UE04 >0, "peligro4",CATEGORIA)))), CATEGORIA)]

TOTAL_NOID   <- TOTAL[CATEGORIA == ""]
TOTAL_NOID[,.(UED1=sum(UED1), UED2=sum(UED2), UED3=sum(UED3), UED4=sum(UED4), UED=sum(UED1 + UED2 + UED3 + UED4),
              UE01=sum(UE01), UE02=sum(UE02), UE03=sum(UE03), UE04=sum(UE04), UE99=sum(UE99), UECE=sum(UE01 + UE02 + UE03 + UE04 + UE99))]

TOTAL_NOID[, trans_04 := fifelse(UE04 < 1 & UE99 > 0.5, pmin(UED4, UE99), 0)]
TOTAL_NOID[, `:=`(  UE04 = UE04 + trans_04,  UE99 = UE99 - trans_04)]

TOTAL_NOID[, trans_03 := fifelse(UE03 < 1 & UE99 > 0.5, pmin(UED3, UE99), 0)]
TOTAL_NOID[, `:=`(UE03 = UE03 + trans_03, UE99 = UE99 - trans_03)]

TOTAL_NOID[, trans_02 := fifelse(UE02 < 1 & UE99 > 0.5, pmin(UED2, UE99), 0)]
TOTAL_NOID[, `:=`(UE02 = UE02 + trans_02, UE99 = UE99 - trans_02)]

TOTAL_NOID[, trans_01 := fifelse(UE99 > 0.5, pmin(UED1, UE99), 0)]
TOTAL_NOID[, `:=`(
  UE01 = UE01 + trans_01,  UE99 = UE99 - trans_01)]

TOTAL_NOID[, c("trans_04", "trans_03", "trans_02", "trans_01") := NULL]

TOTAL_NOID[, UE01:=UE01+UE99]
TOTAL_NOID[, UE99 := UE99-UE99]
TOTAL_NOID[, CATEGORIA:= "confidencial"]

TOTAL <- rbind(TOTAL[CATEGORIA != ""], TOTAL_NOID)

TOTAL[, UE01 := ifelse(CATEGORIA == "beibis", UE99 + UE01, UE01)]
TOTAL[, UE99 := ifelse(CATEGORIA == "beibis", 0, UE99)]
TOTAL[, UE01 := ifelse(CATEGORIA == "peligro1", UE99 + UE01, UE01)]
TOTAL[, UE99 := ifelse(CATEGORIA == "peligro1", 0, UE99)]
TOTAL[, UE02 := ifelse(CATEGORIA == "peligro2", UE99 + UE02, UE02)]
TOTAL[, UE99 := ifelse(CATEGORIA == "peligro2", 0, UE99)]
TOTAL[, UE03 := ifelse(CATEGORIA == "peligro3", UE99 + UE03, UE03)]
TOTAL[, UE99 := ifelse(CATEGORIA == "peligro3", 0, UE99)]
TOTAL[, UE04 := ifelse(CATEGORIA == "peligro4", UE99 + UE04, UE04)]
TOTAL[, UE99 := ifelse(CATEGORIA == "peligro4", 0, UE99)]

# =====================================================================
# FASE XVII: CONSOLIDACIÓN DE TABLAS Y EXPORTACIÓN FINAL
# =====================================================================
UE_DEN <- melt(TOTAL[, .(cve_ent, cve_mun, CATEGORIA, codigo_act, UED1, UED2, UED3, UED4)], id.vars = 1:4)
UE_CEC <- melt(TOTAL[, .(cve_ent, cve_mun, CATEGORIA, codigo_act, UE01, UE02, UE03, UE04)], id.vars = 1:4)

UE_DEN[, ':='(ESTRATO = substr(variable,4,4), UEDEN = value)]
UE_CEC[, ':='(ESTRATO = substr(variable,4,4), UECEC = value)]

UE_DEN[, ':='(variable = NULL, value = NULL)]
UE_CEC[, ':='(variable = NULL, value = NULL)]

UE_LISTA <- merge(UE_DEN, UE_CEC, by =c("cve_ent", "cve_mun", "CATEGORIA", "codigo_act", "ESTRATO" ))

UE_LISTA[, perocu_proxy := fcase(
  ESTRATO == 1, 4.0,   
  ESTRATO == 2, 30.0,  
  ESTRATO == 3, 150.0, 
  ESTRATO == 4, 375.0, 
  default = 0.0
)]

UE_LISTA[, F_p := fcase(
  ESTRATO == 1, 1.0,
  ESTRATO == 2, 1.5,
  ESTRATO == 3, 2.5,
  ESTRATO == 4, 4.5,
  default = 1.0
)]

UE_LISTA[, W_cat := fcase(
  grepl("peligro", CATEGORIA), 1.0,  
  CATEGORIA == "confidencial", 0.9,  
  CATEGORIA == "beibis", 0.8,        
  CATEGORIA == "zoombeee", 0.05,     
  default = 0.5
)]


DENUE[, ':='(cve_ent = as.character(cve_ent), cve_mun = as.character(cve_mun), ESTRATO = ID_ESTRATO)]
UE_LISTA[, ':='(cve_ent = as.character(cve_ent), cve_mun = as.character(cve_mun), ESTRATO = as.character(ESTRATO))]
CE_INEGI[, ':='(cve_ent = as.character(cve_ent), cve_mun = as.character(cve_mun), ESTRATO = as.character(ID_ESTRATO))]


# 1. Definimos los parámetros M y k según la naturaleza del sector
DENUE[, `:=`(
  # k: Velocidad de maduración (valores más altos = madura más rápido)
  k_madurez = fcase(
    sec_2d %in% c("31", "32", "33"), 0.10, # Manufactura: Lento (asíntota a los ~20-30 años)
    sec_2d %in% c("43", "46"), 0.40,       # Comercio: Rápido (asíntota a los ~5-7 años)
    sec_2d %in% as.character(54:81), 0.25, # Servicios: Intermedio
    default = 0.20
  ),
  
  # M: Premio máximo de eficiencia por economías de escala
  M_premio = fcase(
    sec_2d %in% c("31", "32", "33"), 0.70, # Manufactura: Premio altísimo (+70%)
    sec_2d %in% c("43", "46"), 0.20,       # Comercio: Premio bajo (+20%)
    sec_2d %in% as.character(54:81), 0.40, # Servicios: Premio moderado (+40%)
    default = 0.50
  )
)]

# 2. Aplicamos la ecuación asintótica con los parámetros dinámicos
DENUE[UE_LISTA, UECEC := UECEC, on = .( cve_ent, cve_mun, codigo_act, ESTRATO )]
DENUE[is.na(UECEC),]$UECEC <- 0

DENUE[, raw_score := ((perocu_est ^ 0.8) * F_p * W_c * (1 - prob_zombi)) * (1 + M_premio * (1 - exp(-k_madurez * edad_anios)))]
DENUE[, raw_score := ifelse(frank(-raw_score, ties.method = "first") <= UECEC , raw_score, 0), 
      by = .( cve_ent, cve_mun, codigo_act, ESTRATO )]
DENUE[, perocu_proxy := ifelse(raw_score>1e-7, perocu_est, 0)]
DENUE[, raw_score := raw_score + 1e-6, by = .( cve_ent, cve_mun, codigo_act, ESTRATO )]

DENUE[, ':='(k_madurez=NULL, M_premio=NULL)]

UE_LISTA$perocu_proxy<-NULL
UE_LISTA[DENUE[, .(V0 = sum(raw_score, na.rm=T), V1 = sum(perocu_proxy, na.rm=T)), by = .( cve_ent, cve_mun, codigo_act, ESTRATO )], 
         `:=`(Score = i.V0, perocu_proxy = i.V1), on = .( cve_ent, cve_mun, codigo_act, ESTRATO ) ]

UE_LISTA[is.na(Score),]$Score<-0
UE_LISTA[is.na(perocu_proxy),]$perocu_proxy<-0
UE_LISTA[, ScoreCE := (perocu_proxy ^ 0.8) * F_p * W_cat]
UE_LISTA[, ':='(F_p = NULL, W_cat = NULL)]
DENUE[,':='(W_c = NULL, prob_zombi = NULL)]
DENUE[codigo_act == 311412][cve_ent == 1]

write_parquet(UE_LISTA, "/home/rstudio/data/processed/UNECO_FUSION.parquet")
write_parquet(DENUE, "/home/rstudio/data/processed/DENUE.parquet")
write_parquet(CE_INEGI, "/home/rstudio/data/processed/TAB_CE_INEGI.parquet")


 
# Lista temática de variables CE
ce_tematica <- list(
  # 1. Conteos base
  Unidades = c("UE"),
  
  # 2. H: Personal Ocupado (Desglose por dependientes, no dependientes, hombres, mujeres, etc.)
  Personal = c("H001A", "H000A", "H010A", "H020A", "H001B", "H001C", "H001D", "H000B", "H000C", "H000D", "H010B", "H010C", "H010D", "H101A", "H101B", "H101C", "H101D", "H203A", "H203B", "H203C", "H203D", "H020B", "H020C", "H020D"),
  
  # 3. I: Remuneraciones (Sueldos, salarios, utilidades, prestaciones)
  Remuneraciones = c("I000A", "I000B", "I000C", "I000D", "I100A", "I100B", "I100C", "I100D", "I200A", "I200B", "I200C", "I200D"),
  
  # 4. J: Gastos (Consumo de bienes, servicios, materias primas, electricidad, etc.)
  Gastos = c("J000A", "J010A", "J203A", "J300A", "J400A", "J500A", "J600A"),
  
  # 5. M: Ingresos (Por suministro de bienes, servicios, comercialización, etc.)
  Ingresos = c("M000A", "M010A", "M020A", "M030A", "M050A", "M090A", "M091A", "M700A"),
  
  # 6. K: Activos Fijos (Maquinaria, equipo, transporte, inmuebles, compras y ventas de los mismos)
  Activos_Fijos = c("K000A", "K010A", "K020A", "K030A", "K311A", "K042A", "K412A", "K050A", "K610A", "K620A", "K060A", "K070A", "K810A", "K820A", "K910A", "K950A", "K096A", "K976A", "K090A"),
  
  # 7. A: Macromagnitudes (Agregados económicos calculados por el INEGI)
  Macromagnitudes = c("A111A", "A121A", "A131A", "A211A", "A221A", "A511A", "A700A", "A800A"),
  
  # 8. O: Existencias (Inventarios iniciales y finales)
  Existencias = c("O010A", "O020A"),
  
  # 9. P y Q: Características Operativas, TIC, y Financiamiento (Uso de internet, equipo de cómputo, créditos bancarios, etc.)
  TIC_y_Credito = c("P000A", "P000B", "P000C", "P030A", "P030B", "P030C", "P100A", "P100B", "Q000A", "Q000B", "Q000C", "Q000D", "Q010A", "Q020A", "Q030A", "Q400A", "Q900A")
)







# =====================================================================
# FASE XVIII: VERIFICACIÓN Y ASIGNACIÓN DE LLAVES RESIDUALES
# =====================================================================
# [MODIFICADO] Lecturas con Parquet
UE_LISTA   <- read_parquet("/home/rstudio/data/processed/UNECO_FUSION.parquet")
DENUE      <- read_parquet("/home/rstudio/data/processed/DENUE.parquet")
CE_INEGI   <- read_parquet("/home/rstudio/data/processed/TAB_CE_INEGI.parquet")

UE_LISTA   <- UE_LISTA[UEDEN > 0 | UECEC > 0]
totalCE      <- CE_INEGI[KEYTOT == "11111111", ][, .(cve_ent, cve_mun, codigo_act, ID_ESTRATO, UE)]

UE_LISTA[, KEY := paste(cve_ent, cve_mun, codigo_act, ESTRATO, sep="-")]
totalCE[,  KEY := paste(cve_ent, cve_mun, codigo_act, ID_ESTRATO, sep="-")]
UE_LISTA[, ID_ESTRATO := as.integer(ifelse(KEY %in% totalCE$KEY, ESTRATO, 99 ))]
UE_LISTA <- UE_LISTA[order(cve_ent, cve_mun, ID_ESTRATO, codigo_act)]
totalCE  <- totalCE[ order(cve_ent, cve_mun, ID_ESTRATO, codigo_act)]
UE_LISTA[, KEY := NULL]
totalCE[,  KEY := NULL]

UE_LISTA[, ':='(ESTRATO = as.integer(ESTRATO), codigo_act = as.character(codigo_act))]
DENUE[, SECT := substr(codigo_act,1,2)];
DENUE[, SECT := ifelse(SECT %in% c("31", "32", "33"), "31-33", SECT)]
DENUE[, SECT := ifelse(SECT %in% c("48", "49"), "48-49", SECT)]

UE_LISTA[, SECT := substr(codigo_act,1,2)];
UE_LISTA[, SECT := ifelse(SECT %in% c("31", "32", "33"), "31-33", SECT)]
UE_LISTA[, SECT := ifelse(SECT %in% c("48", "49"), "48-49", SECT)]

CE_INEGI[,':='(SUBSECTOR = as.character(SUBSECTOR), RAMA = as.character(RAMA), SUBRAMA = as.character(SUBRAMA),
               CLASE = as.character(CLASE), codigo_act = as.character(codigo_act))]
UE_LISTA[,':='( SECTOR = SECT, SUBSECTOR = substr(codigo_act,1,3), RAMA = substr(codigo_act,1,4),
                SUBRAMA = substr(codigo_act,1,5), CLASE = substr(codigo_act,1,6))]

# (El bloque de balanceo_recursivo se mantiene inalterado)
balanceo_recursivo <- function(dt, nivel, positivo = F) {
  if (nivel > 8 | nivel <= 1) return(invisible(NULL))
  var_padre <- TOTALES[(nivel-1)]
  by_padre  <- JERARQUIA[1:(nivel-1)]
  var_hijo  <- TOTALES[nivel]
  by_hijo   <- JERARQUIA[1:nivel]
  dt[, NUM := sum(Score, na.rm = TRUE), by = by_hijo]
  dt[, ':='(DEN = sum(Score, na.rm = TRUE), ISNA = all(is.na(get(var_hijo)))), by = by_padre]
  aux <- dt[, .(V_PADRE = get(var_padre)[1], V_HIJO = get(var_hijo)[1], HIJOSUS = sum(VARIAB, na.rm=T), ISNA = ISNA[1]), by = by_hijo]
  
  aux_dif <- aux[, .(DIF = V_PADRE[1] - ifelse(all(ISNA), sum(HIJOSUS, na.rm = TRUE), sum(V_HIJO, na.rm = TRUE)), ISNA = ISNA[1]), by = by_padre]
  
  if(positivo) aux_dif[, DIF := pmax(0, DIF)]
  
  dt[aux_dif, DIF := round(i.DIF, 5), on = by_padre]
  if (dt[, any(DEN > 0, na.rm = TRUE)]) {
    dt[, DIF := fifelse(abs(DIF) < 1e-4, 0, DIF)]
    dt[, Imput := round(fifelse(DEN != 0, DIF * (NUM / DEN), 0),8)]

    dt[, Imput := if(all(ISNA)) sum(VARIAB, na.rm=T)+Imput[1] else Imput, by = by_hijo]
    if(positivo){
      dt[, Imput := if(any(Imput < 0, na.rm = TRUE)) NA_real_ else Imput, by = by_padre]
    }

    dt[, (var_hijo) := fifelse(is.na(get(var_hijo)), Imput, get(var_hijo)), by = by_hijo ]
    dt[, ISNA := NULL]
    if (nivel == 8) {
      dt[, ':='( Score  = as.numeric(is.na(VARIAB)) * Score,
                 PerOcu = as.numeric(is.na(VARIAB)) * PerOcu      )]
    }
    dt[, c("NUM", "DIF", "DEN", "Imput") := NULL]
    balanceo_recursivo(dt, nivel + 1, positivo)
  } else {    dt[, c("NUM", "DIF", "DEN") := NULL]  }
  return(invisible(NULL))
}

balanceo_recursivo.int <- function(dt, nivel, positivo = F) {
  if (nivel > 8 | nivel <= 1) return(invisible(NULL))
  var_padre <- TOTALES[(nivel-1)]
  by_padre  <- JERARQUIA[1:(nivel-1)]
  var_hijo  <- TOTALES[nivel]
  by_hijo   <- JERARQUIA[1:nivel]
  dt[, NUM := sum(Score, na.rm = TRUE), by = by_hijo]
  dt[, ':='(DEN = sum(Score, na.rm = TRUE), ISNA = all(is.na(get(var_hijo)))), by = by_padre]
  
  aux <- dt[, .(V_PADRE = get(var_padre)[1], V_HIJO = get(var_hijo)[1], HIJOSUS = sum(VARIAB, na.rm=T), ISNA = ISNA[1]), by = by_hijo]
  aux_dif <- aux[, .(DIF = V_PADRE[1] - ifelse(all(ISNA), sum(HIJOSUS, na.rm = TRUE), sum(V_HIJO, na.rm = TRUE)), ISNA = ISNA[1]), by = by_padre]
  
  if(positivo) aux_dif[, DIF := pmax(0, DIF)]
  
  dt[aux_dif, DIF := round(i.DIF, 5), on = by_padre]
  if (dt[, any(DEN > 0, na.rm = TRUE)]) {
    dt[, DIF := fifelse(abs(DIF) < 1e-4, 0, DIF)]
    
    aux_imp <- dt[ is.na(get(var_hijo)) & DEN > 0,
                   .(NUM = NUM[1], DEN = DEN[1], DIF = DIF[1], ISNA = ISNA[1], TOTSAT = sum(VARIAB, na.rm=T)),
                   by = by_hijo]
    if (nrow(aux_imp) > 0) {
      aux_imp[, Exact := DIF * (NUM / DEN)]
      aux_imp[, Exact := if(all(ISNA)) TOTSAT + Exact[1] else Exact, by = by_hijo]
      #aux_imp[, Exact := fifelse(all(ISNA), TOTSAT+Exact[1], Exact), by = by_hijo]
      
      if(positivo){
        aux_imp[, Exact := if(any(Exact < 0, na.rm = TRUE)) NA_real_ else Exact, by = by_padre]
        #print(aux_imp[cve_ent == 9 & cve_mun == 12][SECTOR    == 51 ])
      }
      
      aux_imp[, Int_part := floor(Exact)]
      aux_imp[, Frac_part := Exact - Int_part]
      aux_imp[, Faltan := round(round(DIF[1]) - sum(Int_part)), by = by_padre]
      aux_imp[, Rank := frank(-Frac_part, ties.method = "first"), by = by_padre]
      aux_imp[, Imput_Discreta := Int_part + fifelse(Rank <= Faltan, 1, 0)]
      
      dt[aux_imp, Imput := i.Imput_Discreta, on = by_hijo]
    } else {      dt[, Imput := 0]    }
    dt[is.na(Imput), Imput := 0]
    dt[, (var_hijo) := fifelse(is.na(get(var_hijo)) & !is.na(DIF), Imput, get(var_hijo))]
    if (nivel == 8) {
      dt[, ':='( Score  = as.numeric(is.na(VARIAB)) * Score,
                 PerOcu = as.numeric(is.na(VARIAB)) * PerOcu )]
    }
    cols_to_remove <- intersect(names(dt), c("NUM", "DIF", "DEN", "Imput"))
    if(length(cols_to_remove) > 0) dt[, (cols_to_remove) := NULL]
    balanceo_recursivo.int(dt, nivel + 1, positivo)
  } else {
    cols_to_remove <- intersect(names(dt), c("NUM", "DIF", "DEN", "Imput"))
    if(length(cols_to_remove) > 0) dt[, (cols_to_remove) := NULL]
  }
  return(invisible(NULL))
}

Variables  <-
  c("H001A", "H000A", "H010A", "H020A", "I000A", "J000A", "K000A", "M000A", "A111A", "A121A", "A131A", "A211A",
    "A221A", "P000C", "Q000A", "Q000B", "A700A", "A800A", "Q000C", "Q000D", "P000A", "P000B", "O010A", "O020A",
    "M700A", "P030C", "A511A", "M020A", "M050A", "M091A", "H001B", "H001C", "H001D", "H000B", "H000C", "H000D",
    "H010B", "H010C", "H010D", "H101A", "H101B", "H101C", "H101D", "H203A", "H203B", "H203C", "H203D", "H020B",
    "H020C", "H020D", "I000B", "I000C", "I000D", "I100A", "I100B", "I100C", "I100D", "I200A", "I200B", "I200C",
    "I200D", "J010A", "J203A", "J300A", "J400A", "J500A", "J600A", "K010A", "K020A", "K030A", "K311A", "K042A",
    "K412A", "K050A", "K610A", "K620A", "K060A", "K070A", "K810A", "K820A", "K910A", "K950A", "K096A", "K976A",
    "K090A", "M010A", "M030A", "M090A", "P100A", "P100B", "P030A", "P030B", "Q010A", "Q020A", "Q030A", "Q400A",
    "Q900A")

vars_personal <- 
  c(  "H001A", "H001B", "H001C",  "H000A", "H000B", "H000C",   "H010A", "H010B", "H010C",   "H020A", "H020B", "H020C",
      "H101A", "H101B", "H101C",   "H203A", "H203B", "H203C",   "I000A", "I000B", "I000C",   "I100A", "I100B", "I100C",   
      "I200A", "I200B", "I200C"  )

Variables  <- unique(c(vars_personal, Variables))


# A. Variables Reales (PUEDEN SER NEGATIVAS)
# Representan márgenes de ganancia/pérdida, variaciones de inventario o inversión neta.
vars_reales <- c(
  "A131A", # Valor Agregado Censal Bruto
  "A211A", # Inversión total (puede ser negativa si venden más maquinaria de la que compran)
  "A221A", # Variación total de existencias (consumo de inventarios)
  "A511A", # Formación bruta de capital fijo
  "K000A"  # Inversión total en activos fijos (versión desagregada de A211A)
)

# B. Variables Estrictamente No Negativas (PISO EN CERO)
# Conteos físicos, ingresos brutos, gastos brutos y remuneraciones.
vars_totales <- c("UE", "H001A", "H000A", "H010A", "H020A", "I000A", "J000A", "K000A", "M000A", "A111A", "A121A", "A131A", "A211A", "A221A", "P000C", "Q000A", "Q000B", "A700A", "A800A", "Q000C", "Q000D", "P000A", "P000B", "O010A", "O020A", "M700A", "P030C", "A511A", "M020A", "M050A", "M091A", "H001B", "H001C", "H001D", "H000B", "H000C", "H000D", "H010B", "H010C", "H010D", "H101A", "H101B", "H101C", "H101D", "H203A", "H203B", "H203C", "H203D", "H020B", "H020C", "H020D", "I000B", "I000C", "I000D", "I100A", "I100B", "I100C", "I100D", "I200A", "I200B", "I200C", "I200D", "J010A", "J203A", "J300A", "J400A", "J500A", "J600A", "K010A", "K020A", "K030A", "K311A", "K042A", "K412A", "K050A", "K610A", "K620A", "K060A", "K070A", "K810A", "K820A", "K910A", "K950A", "K096A", "K976A", "K090A", "M010A", "M030A", "M090A", "P100A", "P100B", "P030A", "P030B", "Q010A", "Q020A", "Q030A", "Q400A", "Q900A")

vars_no_negativas <- setdiff(vars_totales, vars_reales)


MICRODATA  <- UE_LISTA[, .(UECEC, UEDEN, SCORES = sum(ScoreCE, na.rm = TRUE), PEROCUP = sum(perocu_proxy*UECEC, na.rm=T)),
                       by = .(cve_ent, cve_mun, SECTOR = SECT, SUBSECTOR, RAMA, SUBRAMA, CLASE, codigo_act, ESTRATO, CATEGORIA)]
BASETABLE  <- UE_LISTA[, .(Score = sum(ScoreCE, na.rm = TRUE), PerOcu = sum(perocu_proxy*UECEC, na.rm=T)),
                       by = .(cve_ent, cve_mun, SECTOR = SECT, SUBSECTOR, RAMA, SUBRAMA, CLASE, codigo_act, ESTRATO)]
var <- "H001A" 

var <- "J000A"

library(foreach)
library(doParallel)
# 1. Detectar el número de núcleos disponibles en tu contenedor Docker
num_cores <- detectCores() - 2 
# 2. Registrar el clúster paralelo
cl <- makeCluster(num_cores)
registerDoParallel(cl)
# 3. Paralelizar el bucle
setDTthreads(1)
Res_Input <- 
  foreach(var = Variables, .packages = "data.table", .errorhandling = "remove" ) %dopar% {
          
         
    
    SCORES     <- copy(BASETABLE)
         positivo   <- F
         if (var %in% vars_personal){
           SCORES[, Score := PerOcu]
         }
         if (var %in% vars_no_negativas){
           positivo   <- T
         }
         
         TOTALES    <-  CE_INEGI[KEYTOT == "11111111"][, .(cve_ent, cve_mun, SECTOR, SUBSECTOR,  RAMA, SUBRAMA, CLASE, codigo_act, ESTRATO = ID_ESTRATO, Input = get(var))]
         SCORES[TOTALES, VARIAB := i.Input,  on = .(cve_ent, cve_mun, SECTOR,SUBSECTOR,  RAMA, SUBRAMA, CLASE, codigo_act, ESTRATO)]
         
         TOTALES    <- CE_INEGI[KEYTOT == "11111110"][, .(cve_ent, cve_mun, SECTOR, SUBSECTOR,  RAMA, SUBRAMA, CLASE, Input = get(var))]
         SCORES[TOTALES, TOTxCLASE := i.Input,  on = .(cve_ent, cve_mun, SECTOR,SUBSECTOR,  RAMA, SUBRAMA, CLASE)]
         
         TOTALES    <- CE_INEGI[KEYTOT == "11111100"][, .(cve_ent, cve_mun, SECTOR, SUBSECTOR,  RAMA, SUBRAMA, Input = get(var))]
         SCORES[TOTALES, TOTxSRM := i.Input,  on = .(cve_ent, cve_mun, SECTOR,SUBSECTOR,  RAMA, SUBRAMA)]
         
         TOTALES    <- CE_INEGI[KEYTOT == "11111000"][, .(cve_ent, cve_mun, SECTOR, SUBSECTOR,  RAMA, Input = get(var))]
         SCORES[TOTALES, TOTxRAM := i.Input,  on = .(cve_ent, cve_mun, SECTOR,SUBSECTOR,  RAMA)]
         
         TOTALES    <- CE_INEGI[KEYTOT == "11110000"][, .(cve_ent, cve_mun, SECTOR, SUBSECTOR,  Input = get(var))]
         SCORES[TOTALES, TOTxSSC := i.Input,  on = .(cve_ent, cve_mun, SECTOR, SUBSECTOR)]
         
         TOTALES    <- CE_INEGI[KEYTOT == "11100000"][, .(cve_ent, cve_mun, SECTOR, Input = get(var))]
         SCORES[TOTALES, TOTxSEC := i.Input,  on = .(cve_ent, cve_mun, SECTOR)]
         
         TOTALES    <- CE_INEGI[KEYTOT == "11000000"][, .(cve_ent, cve_mun, Input = get(var))]
         SCORES[TOTALES, TOTxMUN := i.Input,  on = .(cve_ent, cve_mun)]
         
         TOTALES    <- CE_INEGI[KEYTOT == "10000000"][, .(cve_ent, Input = get(var))]
         SCORES[TOTALES, TOTxENT := i.Input,  on = .(cve_ent)]
         
         SCORES  <- SCORES[order(cve_ent, cve_mun, codigo_act)]
         SCORES[, ':='(Score = (is.na(VARIAB))*Score, PerOcu = (is.na(VARIAB))*PerOcu)]
         
         TIPOVAR  <- class(SCORES$VARIAB)
         SCORES[ , VARIAB := ifelse(!is.na(VARIAB ), VARIAB, 
                                    ifelse(Score<1e-6, 0, VARIAB)     )]
         
         JERARQUIA <- c("cve_ent", "cve_mun", "SECTOR", "SUBSECTOR",  "RAMA", "SUBRAMA", "CLASE", "ESTRATO")
         TOTALES   <- c("TOTxENT", "TOTxMUN", "TOTxSEC", "TOTxSSC", "TOTxRAM", "TOTxSRM", "TOTxCLASE", "VARIAB")
         nivel <- 8
         
         
         for (nivel in 8:2){
           var_padre <- TOTALES[(nivel-1)]
           by_padre  <- JERARQUIA[1:(nivel-1)]
           var_hijo  <- TOTALES[nivel]
           by_hijo   <- JERARQUIA[1:nivel]
           COND      <- T
           aux_dif   <- data.table(NULL)
           
           while(dim(aux_dif)[1]>0|COND){
             COND  <- F
             
             aux <- SCORES[, .(TOTxPADRE = get(var_padre)[1], TOTxHIJO = get(var_hijo)[1]), by = by_hijo]
             aux[, ':='(count = .N, VALIDS = sum(!is.na(TOTxHIJO))), by = by_padre]
             aux_dif <- aux[count >1][count- VALIDS==1][!is.na(TOTxPADRE)]
             
             aux_dif[, TOTxHIJO  := ifelse(is.na(TOTxHIJO), TOTxPADRE - sum(TOTxHIJO, na.rm=T), TOTxHIJO), by = by_padre]
             
             SCORES[aux_dif, TOTxHIJO := i.TOTxHIJO, on = by_hijo]
             SCORES[, (var_hijo) := (ifelse(is.na(get(var_hijo)), TOTxHIJO, get(var_hijo))) ]
             SCORES[, TOTxHIJO := NULL]
             
             
             aux <- SCORES[, .(TOTxPADRE = get(var_padre)[1], TOTxHIJO = get(var_hijo)[1]), by = by_hijo]
             aux[, ':='(TOTxPADRE0 = sum(TOTxHIJO) ), by = by_padre]
             aux_dif <- aux[is.na(TOTxPADRE)][!is.na(TOTxPADRE0)]
             
             SCORES[aux_dif, TOTxPADRE := i.TOTxPADRE0, on = by_hijo]
             SCORES[, (var_padre) := (ifelse(is.na(get(var_padre)), TOTxPADRE, get(var_padre))) ]
             SCORES[, TOTxPADRE := NULL]
             
             aux <- SCORES[, .(TOTxPADRE = get(var_padre)[1], TOTxHIJO = get(var_hijo)[1]), by = by_hijo]
             aux[, ':='(count = .N, VALIDS = sum(!is.na(TOTxHIJO))), by = by_padre]
             aux_dif <- aux[count >1][count- VALIDS==1][!is.na(TOTxPADRE)]
             print(nivel)
             
             
           }
         }
         
         #SCORES[SUBSECTOR == 221][cve_mun ==1][cve_ent ==1]  
         #print(SCORES[cve_ent == 9 & cve_mun == 12][SECTOR    == 51 ])
         
         for (nivel in 8:3) {
           
           var_padre <- TOTALES[(nivel-1)]
           by_padre  <- JERARQUIA[1:(nivel-1)]
           var_hijo  <- TOTALES[nivel]
           by_hijo   <- JERARQUIA[1:nivel]
           
           if(TIPOVAR == "integer" ){   balanceo_recursivo.int(SCORES, nivel, positivo)
           }else{     balanceo_recursivo(SCORES, nivel, positivo)     }
           #    print(SCORES[cve_ent == 9 & cve_mun == 12][SECTOR    == 51 ])
           #    byebye   <-     JERARQUIA[1:3]
           #    print(SCORES[,.(TOTxMUN [1], TOTxSEC [1], sum(VARIAB*(VARIAB>0),na.rm=T) , sum(VARIAB<0) ), by = byebye][cve_ent == 9 & cve_mun == 12
           #                  ][,.(cve_ent,cve_mun, SECTOR,  V1,  V2, V3, sum(V3, na.rm=T), sum(V4, na.rm=T))])
           
           for (m in 1:7) {
             var_macro <- TOTALES[m]
             by_macro  <- JERARQUIA[1:m]
             SCORES[, DIF_MACRO := na.omit(get(var_macro))[1] - sum(VARIAB, na.rm = TRUE), by = by_macro]
             SCORES[abs(DIF_MACRO) <= 1e-4 & is.na(VARIAB), VARIAB := 0]
             SCORES[abs(DIF_MACRO) <= 1e-4, ':='(Score = 0, PerOcu = 0)]
           }
           SCORES[, DIF_MACRO := NULL]
           
           for (n in 7:1) {
             var_int <- TOTALES[n]
             by_int  <- JERARQUIA[1:n]
             SCORES[, TotUpL :=  sum(VARIAB), by = by_int]
             SCORES[, c(var_int) := ifelse(is.na(get(var_int)) & !is.na(TotUpL), TotUpL, get(var_int))]
             SCORES[, TotUpL :=  NULL]
           }
           
         }
         
         SCORES <- SCORES[,.(cve_ent, cve_mun, codigo_act, ESTRATO, VARIAB)]
         SCORES[, (var) := VARIAB]
         SCORES[, VARIAB := NULL]
         return(SCORES)
}

# 4. Detener el clúster al finalizar
stopCluster(cl)
setDTthreads(4)

dt_final <- Reduce(function(x, y) merge(x, y, by = c("cve_ent", "cve_mun", "codigo_act", "ESTRATO"), all = TRUE), Res_Input)
MICRODATA  <- merge(MICRODATA, dt_final, by = c("cve_ent", "cve_mun", "codigo_act", "ESTRATO"))


dicc_6_dig <- data.table(
  scian = c("624410", "812110", "463211", "311830", "722412", "468411", "468211", "811111", "811112"),
  p_M = c(0.95, 0.85, 0.80, 0.65, 0.35, 0.20, 0.15, 0.05, 0.05))

dicc_4_dig <- data.table(
  scian = c("3152", "6111", "6211", "3116", "3361", "3321", "4852", "4841"),
  p_M = c(0.75, 0.70, 0.65, 0.25, 0.25, 0.15, 0.10, 0.10))

dicc_2_dig <- data.table(  scian = c("21", "23", "11"),  p_M = c(0.10, 0.05, 0.15))

MICRODATA[, c("s_6", "s_4", "s_2") := .(
  substr(as.character(codigo_act), 1, 6),  substr(as.character(codigo_act), 1, 4),
  substr(as.character(codigo_act), 1, 2))]

MICRODATA[dicc_6_dig, p_M_6 := i.p_M, on = .(s_6 = scian)]
MICRODATA[dicc_4_dig, p_M_4 := i.p_M, on = .(s_4 = scian)]
MICRODATA[dicc_2_dig, p_M_2 := i.p_M, on = .(s_2 = scian)]

MICRODATA[, Prob_Muj := fcoalesce(p_M_6, p_M_4, p_M_2, 0.50)]
MICRODATA[, Prob_Hom := 1 - Prob_Muj]

cols_to_remove <- c("s_6", "s_4", "s_2", "p_M_6", "p_M_4", "p_M_2")
MICRODATA[, (cols_to_remove) := NULL]

# [MODIFICADO] Bloqueo de CSV/RData a Parquet
# save(MICRODATA, file = ".../CENECO Micro.RData")
# write.csv(MICRODATA, file=".../CENECO Micro.csv")
write_parquet(MICRODATA, "/home/rstudio/data/processed/CENECO_Micro.parquet")




MICRODATA <- read_parquet("/home/rstudio/data/processed/CENECO_Micro.parquet")

DENUE[, ':='(codigo_act = as.character(codigo_act), ESTRATO = as.character(ID_ESTRATO), cve_mun = as.character(cve_mun))]
MICRODATA[, ':='(codigo_act = as.character(codigo_act), ESTRATO = as.character(ESTRATO), 
                 cve_mun = as.character(cve_mun) )]

DENUE_MICRO  <- merge(DENUE, MICRODATA, by = c("cve_ent", "cve_mun", "codigo_act", "ESTRATO"))
GRUPO    <- c("cve_ent", "cve_mun", "codigo_act", "ESTRATO")
DENUE_MICRO[, UECEC := UECEC.x]

for (var in c("H000A", "H001A", "H010A", "H020A", "H101A", "H203A", "I000A", "I100A", "I200A")){
  VarMuj  <- paste(substr(var, 1, nchar(var)-1), "C", sep="")
  VarHom  <- paste(substr(var, 1, nchar(var)-1), "B", sep="")
  
  DENUE_MICRO[, c(VarMuj) := (Prob_Muj*get(var))]
  DENUE_MICRO[, c(VarHom) := (Prob_Hom*get(var))]
}

DENUE_MICRO[, Rank := frank(-raw_score, ties.method = "first"), by = .(cve_ent, cve_mun, codigo_act, ESTRATO )]
DENUE_MICRO[, RawScore:= fifelse(Rank <= UECEC, raw_score, 0)]

for (var in Variables){
  DENUE_MICRO[, DEN := sum(RawScore), by = GRUPO]
  DENUE_MICRO[, c(var) := ifelse(DEN>0, get(var)*(RawScore/DEN), 0)]
  DENUE_MICRO[, DEN := NULL]
}

# [MODIFICADO] Bloqueo de CSV/RData a Parquet
write_parquet(DENUE_MICRO, "/home/rstudio/data/processed/DENUExCENECO.parquet")






DENUE_MICRO <- as.data.table(read_parquet("/home/rstudio/data/processed/DENUExCENECO.parquet"))

# -------------------------------------------------------------------------
# 2. Creación de Friccion_Base (Enfoque Híbrido Corregido con Logaritmo)
# A) Componente Topológico: Densidad del Micro-nodo suavizada por Logaritmo
DENUE_MICRO[, Densidad_Unidades := .N, by = ID_Micro_Nodos]

# Suavizamos la hiper-concentración para no aplastar el reescalamiento
DENUE_MICRO[, Log_Densidad := log(Densidad_Unidades + 1)]

# Creamos el Factor de Hacinamiento sobre el Logaritmo.
# Las zonas menos densas tendrán factor 1.0. Las hiper-densas llegarán hasta 1.5.
DENUE_MICRO[, Factor_Hacinamiento := 1 + ( (Log_Densidad - min(Log_Densidad)) / 
                                             (max(Log_Densidad) - min(Log_Densidad)) ) * 0.5]

# B) Componente de Capacidad: Inversa al personal ocupado
DENUE_MICRO[, Friccion_Cap := fcase(
  is.na(H001A) | H001A == 0, 1.00,  H001A <= 5,   0.90,  H001A <= 30,  0.70,  H001A <= 100, 0.40,
  H001A > 100,  0.15,  default = 1.00
  )]

# La fricción decae exponencialmente a medida que aumenta el personal.
# exp(-0.02 * H001A) asegura que una micro (1 emp) tenga ~0.98 de fricción
# y una ancla (100 emp) tenga ~0.13, pero en una curva suave y continua.

DENUE_MICRO[, Friccion_Cap := fifelse(is.na(H001A) | H001A == 0, 1.00, exp(-0.02 * H001A))]

# Nos aseguramos de que no baje de un umbral operativo mínimo (ej. 0.05)
DENUE_MICRO[, Friccion_Cap := pmax(Friccion_Cap, 0.05)]

# C) Fusión Híbrida
DENUE_MICRO[, Friccion_Base := Friccion_Cap * Factor_Hacinamiento]

# D) Re-escalamiento Min-Max (0 a 1) para la matriz final
DENUE_MICRO[, Friccion_Base := (Friccion_Base - min(Friccion_Base)) / 
              (max(Friccion_Base) - min(Friccion_Base))]

# Limpieza profunda para Parquet
DENUE_MICRO[, c("Densidad_Unidades", "Log_Densidad", "Factor_Hacinamiento", "Friccion_Cap") := NULL]

# -------------------------------------------------------------------------


# -------------------------------------------------------------------------
# 1. Generación de Vulnerabilidad al Efectivo (is_cash)
# Basado en los primeros dígitos del SCIAN. Asignamos una probabilidad de 
# dependencia del efectivo operativo.

# 46: Comercio al por menor (Abarrotes, mercados)
# 72: Servicios de alojamiento y preparación de alimentos (Fondas, taquerías)
# 81: Otros servicios, excepto actividades gubernamentales (Peluquerías, talleres)
# 43: Comercio al por mayor (Dependencia media)
# 31-33, 51, 52: Manufactura, Info, Finanzas (Altamente bancarizados)

# Asignación base por rama (la que ya tienes)
DENUE_MICRO[, cash_base := fcase(
  substr(codigo_act, 1, 2) %in% c("46", "72", "81"), 1.0,  
  substr(codigo_act, 1, 2) %in% c("43", "48", "49"), 0.5,  
  substr(codigo_act, 1, 2) %in% c("31", "32", "33", "51", "52", "55"), 0.1, 
  default = 0.3 
)]

# Modulador de Formalización: A mayor tamaño, menor uso relativo de efectivo puro
# Las empresas grandes dentro del comercio al por menor tienden a bancarizarse
DENUE_MICRO[, is_cash := cash_base * exp(-0.01 * H001A)]
DENUE_MICRO[, is_cash := pmax(is_cash, 0.05)] # Piso mínimo
DENUE_MICRO[, cash_base := NULL]

# -------------------------------------------------------------------------
# 1. Generación de is_ancla (Motores Económicos / Polos Gravitacionales)
# Identificamos unidades que aseguran resiliencia a largo plazo.

DENUE_MICRO[, is_ancla := fcase(
  is.na(H001A) | H001A == 0, 0.0,
  H001A >= 100, 1.0,  # Regla Universal de Capacidad: Cualquier operación masiva es ancla
  substr(codigo_act, 1, 3) == "462" & H001A >= 30, 1.0, # Regla Sectorial: Tiendas de autoservicio/departamentales (SCIAN 462) a partir de tamaño mediano
  substr(codigo_act, 1, 3) %in% c("611", "622") & H001A >= 50, 1.0,# Regla Sectorial: Hospitales (622) y Universidades/Escuelas grandes (611)
  substr(codigo_act, 1, 3) == "522" & H001A >= 20, 1.0,# Regla Sectorial: Bancos / Intermediación crediticia (522)
  default = 0.0
)]

# -------------------------------------------------------------------------
# 2. Generación de is_espuma (Relleno de Clúster / Alta Volatilidad)
# Micro-negocios altamente sensibles a choques económicos.

DENUE_MICRO[, is_espuma := fcase(
  is.na(H001A) | H001A == 0, 1.0, # Asumimos informalidad/volatilidad extrema sin datos
  H001A <= 5 & substr( codigo_act, 1, 2) %in% c("46", "72", "81"), 1.0, # Micro-unidades (<= 5 empleados) en sectores de consumo inmediato o servicios básicos
  default = 0.0        # 46 (Comercio al por menor), 72 (Alimentos y bebidas), 81 (Servicios personales)
)]
# -------------------------------------------------------------------------



# Aseguramos que DENUE_MICRO tenga la jerarqu?a cargada
# DENUE_MICRO[, .(ID_Micro_Nodos, ID_Macro_Nodos)]
# A) Entrop?a Ponderada (Nivel Micro hacia Macro)
# Calculamos la entrop?a por Micro-nodo primero
aux_entropia_micro <- DENUE_MICRO[H001A > 0, .(PerOcu_Rama = sum(H001A, na.rm = TRUE)),
                                  by = .(ID_Macro_Nodos, ID_Micro_Nodos, RAMA = substr(codigo_act, 1, 4))]

aux_entropia_micro[, P_s := PerOcu_Rama / sum(PerOcu_Rama), by = ID_Micro_Nodos]
idx_entropia_micro <- aux_entropia_micro[, .(Indice_Entropia = -sum(P_s * log(P_s))), by = .(ID_Macro_Nodos, ID_Micro_Nodos)]

# Agregamos al nivel Macro ponderando por empleo total del micro-nodo
idx_entropia_final <- idx_entropia_micro[aux_entropia_micro[, .(Total_Micro = sum(PerOcu_Rama)), by = ID_Micro_Nodos], on = "ID_Micro_Nodos"]
idx_entropia_macro <- idx_entropia_final[, .(Entropia_Macro = weighted.mean(Indice_Entropia, Total_Micro)), by = ID_Macro_Nodos]

# B) Mixed-Use Ponderado por Fricci?n (Sensibilidad al nodo)
# El mixed-use ahora se ve afectado por la capacidad de carga (Friccion_Base)
aux_mixed <- DENUE_MICRO[, .(Num_Unidades = .N,
                             Friccion_Prom = mean(Friccion_Base)),
                         by = .(ID_Macro_Nodos, ID_Micro_Nodos, SECTOR = substr(codigo_act, 1, 2))]

# El "Score" ahora es la inversa de la especializaci?n sectorial dentro del Macro-nodo
aux_mixed[, M_c := Num_Unidades / sum(Num_Unidades), by = ID_Macro_Nodos]
idx_mixed_macro <- aux_mixed[, .(Mixed_Use_Score = (1 - sum(M_c^2)) * mean(Friccion_Prom)), by = ID_Macro_Nodos]

# La agregaci?n ahora es expl?citamente jer?rquica
# Agregaci?n Maestra Integrando TODOS los ?ndices de inter?s
TABLA_CLUSTERS <- DENUE_MICRO[, .(
  # 1. Variables de Volumen
  Pob_Flotante = sum(H001A, na.rm = TRUE),
  Masa_Salarial = sum(J000A, na.rm = TRUE),

  # 2. Variables de Riesgo y Estructura
  Indice_Zombificacion = 1 - (sum(H001A > 0, na.rm = TRUE) / .N),
  Vuln_Efectivo = sum(is_cash * H001A, na.rm = TRUE) / sum(H001A + 1e-9, na.rm = TRUE),

  # 3. Componentes para ?ndices Ponderados
  Tot_Ancla  = sum(H001A * is_ancla, na.rm = TRUE),
  Tot_Espuma = sum(H001A * is_espuma, na.rm = TRUE),

  # 4. Par?metros de Atracci?n y Fricci?n (Centro de masa ponderado)
  Lat_polo = sum(latitud * H001A, na.rm = TRUE) / sum(H001A + 1e-9, na.rm = TRUE),
  Lon_polo = sum(longitud * H001A, na.rm = TRUE) / sum(H001A + 1e-9, na.rm = TRUE),
  FAC_SOCECO = log10(1 + sum(J000A, na.rm = TRUE)) * 0.05,
  VAL_FRIC   = sum(Friccion_Base * H001A, na.rm = TRUE) / sum(H001A + 1e-9, na.rm = TRUE)
), by = .(ID_Macro_Nodos)]

# C?lculo de ?ndices derivados sobre la tabla ya agregada
TABLA_CLUSTERS[, Tasa_Resiliencia := log(1 + fifelse(Tot_Espuma == 0, Tot_Ancla, Tot_Ancla / Tot_Espuma))]

# Limpieza final de apoyos
TABLA_CLUSTERS[, c("Tot_Ancla", "Tot_Espuma") := NULL]

# Fusi?n con los ?ndices de diversidad (Entrop?a y Mixed Use) calculados previamente
TABLA_CLUSTERS[idx_entropia_macro, Indice_Entropia := i.Entropia_Macro, on = "ID_Macro_Nodos"]
TABLA_CLUSTERS[idx_mixed_macro, Mixed_Use_Score := i.Mixed_Use_Score, on = "ID_Macro_Nodos"]

# Relleno de NAs estructurales
cols_idx <- c("Indice_Entropia", "Mixed_Use_Score")
TABLA_CLUSTERS[, (cols_idx) := lapply(.SD, function(x) fifelse(is.na(x), 0, x)), .SDcols = cols_idx]
TABLA_CLUSTERS    <- TABLA_CLUSTERS[ID_Macro_Nodos != 0][ Indice_Entropia > 0 & Pob_Flotante> 0]

#save(TABLA_CLUSTERS, file = "C:/Users/TheAdolf/PycharmProjects/Py11SparkProj/data/denue/MasasEconomicas.RData")
write.csv(TABLA_CLUSTERS, file="/home/rstudio/data/processed/MasasEconomicas.csv",
          row.names=FALSE)



summary(TABLA_CLUSTERS[ ID_Macro_Nodos != 0 ][ Indice_Entropia > 0 & Pob_Flotante> 0, 
                        .( Pob_Flotante, Masa_Salarial, Indice_Zombificacion, Vuln_Efectivo, FAC_SOCECO,
                           VAL_FRIC, Tasa_Resiliencia = log(1+Tasa_Resiliencia), Indice_Entropia, Mixed_Use_Score)])

plot(TABLA_CLUSTERS[ ID_Macro_Nodos != 0 ][ Indice_Entropia > 0 & Pob_Flotante> 0,
                     .( Pob_Flotante, Masa_Salarial, Indice_Zombificacion, Vuln_Efectivo, FAC_SOCECO,
                     VAL_FRIC, Tasa_Resiliencia = log(1+Tasa_Resiliencia), Indice_Entropia, Mixed_Use_Score)],
     cex=0.5)


# ?Qu? actividades dominan los nodos de entrop?a cero?
DENUE_MICRO[H001A>0][ID_Macro_Nodos %in% TABLA_CLUSTERS[Indice_Entropia == 0, ID_Macro_Nodos],
                     
                     .N, by = .(ID_Macro_Nodos, categoria_desarrollo)]









































# ==============================================================================

# 8. MODELO GRAVITACIONAL (PROBABILIDAD DE FLUJO)

# ==============================================================================



# ***SE REQUIERE UNA MATRIZ DE DISTANCIAS/COSTOS (ORIGEN-DESTINO)***

# Debe ser un data.table con formato: [Cluster_Origen, Cluster_Destino, Distancia]

# MATRIZ_OD <- fread("tu_matriz_distancias.csv")



# ***SE REQUIEREN LOS PAR?METROS ESPACIALES***

# alfa <- 1.0  # Elasticidad de la atracci?n

# beta <- 2.0  # Coeficiente de fricci?n (decaimiento cuadr?tico)



# Suponiendo que tienes la matriz cargada, el c?lculo vectorizado ser?a:



# 1. Pegamos la masa de Atracci?n (Ej. Poblaci?n Flotante) al destino

# MATRIZ_OD[TABLA_CLUSTERS, Atraccion_Destino := i.Pob_Flotante, on = .(Cluster_Destino = Clusters)]



# 2. Evitamos distancias cero para no generar infinitos (auto-interacci?n)

# MATRIZ_OD[Distancia == 0, Distancia := 0.001]



# 3. Calculamos la utilidad bruta (Atracci?n / Fricci?n)

# MATRIZ_OD[, Utilidad := (Atraccion_Destino^alfa) / (Distancia^beta)]



# 4. Calculamos la probabilidad de flujo normalizando por la suma de utilidades desde cada origen

# MATRIZ_OD[, Prob_Flujo := Utilidad / sum(Utilidad, na.rm = TRUE), by = Cluster_Origen]



# (Opcional) Si quieres inyectar Demanda/Liquidez desde el origen

# MATRIZ_OD[TABLA_CLUSTERS, Demanda_Origen := i.Masa_Salarial_Latente, on = .(Cluster_Origen = Clusters)]

# MATRIZ_OD[, Flujo_Capital := Demanda_Origen * Prob_Flujo]



















































#summary(TABLA_CLUSTERS[ID_Macro_Nodos != 0][Pob_Flotante > 10, .( Pob_Flotante, Masa_Salarial, Indice_Zombificacion, Vuln_Efectivo, FAC_SOCECO,

#                    VAL_FRIC, Tasa_Resiliencia = log(1+Tasa_Resiliencia), Indice_Entropia, Mixed_Use_Score)])



#plot(TABLA_CLUSTERS[ID_Macro_Nodos != 0][, .( Pob_Flotante, Masa_Salarial, Indice_Zombificacion, Vuln_Efectivo, FAC_SOCECO,

#                    VAL_FRIC, Tasa_Resiliencia = log(1+Tasa_Resiliencia), Indice_Entropia, Mixed_Use_Score)])





#DENUE_MICRO[ID_Macro_Nodos %in% TABLA_CLUSTERS[Indice_Entropia == 0, ID_Macro_Nodos][H001A>0],

#            .N, by = .(ID_Macro_Nodos,  categoria_desarrollo)]



# ==============================================================================

# 8. MODELO GRAVITACIONAL (PROBABILIDAD DE FLUJO)

# ==============================================================================



# ***SE REQUIERE UNA MATRIZ DE DISTANCIAS/COSTOS (ORIGEN-DESTINO)***

# Debe ser un data.table con formato: [Cluster_Origen, Cluster_Destino, Distancia]

# MATRIZ_OD <- fread("tu_matriz_distancias.csv")



# ***SE REQUIEREN LOS PAR?METROS ESPACIALES***

# alfa <- 1.0  # Elasticidad de la atracci?n

# beta <- 2.0  # Coeficiente de fricci?n (decaimiento cuadr?tico)



# Suponiendo que tienes la matriz cargada, el c?lculo vectorizado ser?a:



# 1. Pegamos la masa de Atracci?n (Ej. Poblaci?n Flotante) al destino

# MATRIZ_OD[TABLA_CLUSTERS, Atraccion_Destino := i.Pob_Flotante, on = .(Cluster_Destino = Clusters)]



# 2. Evitamos distancias cero para no generar infinitos (auto-interacci?n)

# MATRIZ_OD[Distancia == 0, Distancia := 0.001]



# 3. Calculamos la utilidad bruta (Atracci?n / Fricci?n)

# MATRIZ_OD[, Utilidad := (Atraccion_Destino^alfa) / (Distancia^beta)]



# 4. Calculamos la probabilidad de flujo normalizando por la suma de utilidades desde cada origen

# MATRIZ_OD[, Prob_Flujo := Utilidad / sum(Utilidad, na.rm = TRUE), by = Cluster_Origen]



# (Opcional) Si quieres inyectar Demanda/Liquidez desde el origen

# MATRIZ_OD[TABLA_CLUSTERS, Demanda_Origen := i.Masa_Salarial_Latente, on = .(Cluster_Origen = Clusters)]

# MATRIZ_OD[, Flujo_Capital := Demanda_Origen * Prob_Flujo] 

