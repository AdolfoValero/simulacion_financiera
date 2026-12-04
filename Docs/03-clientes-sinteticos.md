# 3. Generación de clientes sintéticos

## Propósito

Crear clientes ficticios con atributos demográficos, socioeconómicos y geográficos que conserven relaciones plausibles para experimentación financiera.

## Flujo identificado

El archivo principal es `scripts/r_scripts/Generación de clientes.R`; existe además una variante en `scripts/r_scripts/05 - Generación de clientes.R`.

1. Lee personas/viviendas preparadas y los indicadores económicos por H3.
2. Asigna índices económicos al punto de vivienda, usando distintas resoluciones H3 cuando están disponibles.
3. Genera atributos demográficos y laborales: edad, sexo, educación, estado civil, dependientes, empresa, empleo y antigüedad laboral.
4. Usa los índices geo-económicos como modificadores de ingresos, gastos, patrimonio y uso del crédito.
5. Simula ingresos, gastos, ahorro, patrimonio, score, deuda, utilización de tarjeta y saldos de cuentas.
6. Asigna identificadores sintéticos y prepara lotes de clientes para almacenamiento o envío.

Las variables se generan mediante distribuciones como lognormal, beta, normal y Poisson, junto con reglas condicionadas por escolaridad y contexto económico. Estos supuestos son parámetros de simulación, no inferencias sobre individuos reales.

## Salidas

El flujo produce una tabla de clientes con campos financieros y socioeconómicos. Dependiendo de la variante, escribe datasets Parquet o envía registros JSON al tópico Kafka `clientes`, junto con `batch_id` y `fecha_envio`.

## Consideraciones de calidad

- Mantener identificadores reproducibles y únicos entre lotes y períodos.
- Fijar y registrar semillas aleatorias por corrida; los scripts no mantienen un esquema uniforme de semillas.
- Validar dominios, nulos, rangos, consistencia entre ingresos/gastos y privacidad sintética.
- Revisar los modificadores geo-económicos: un multiplicador basado en z-scores puede producir valores negativos o magnitudes extremas si no se acota.
- Evitar datos de contacto que parezcan utilizables. Teléfonos, correos y códigos postales generados deben marcarse explícitamente como ficticios.

## Estado

Hay lógica sustancial de generación en R, pero la ejecución depende de insumos externos y rutas locales. No hay pruebas automáticas de distribución, integridad referencial ni calidad del dataset final.
