# 4. Productos, cuentas e historial financiero

## Propósito

Relacionar clientes con productos financieros y construir un historial mensual para simular ciclos de vida, pagos, saldos y eventos de riesgo.

## Productos de crédito

En `scripts/r_scripts/Generación de clientes.R` y `scripts/r_scripts/05 - Generación de clientes.R` se generan entre uno y varios productos por cliente, con tipos como tarjeta, crédito personal y automotriz. Los campos incluyen monto, plazo, pago fijo, fecha de apertura y probabilidad de mora derivada del score.

## Evolución mensual

El historial expande cada producto por su vida/plazo y estima por mes:

- Mora y días de atraso.
- Pago efectuado, pago mínimo y saldo pendiente.
- Cambios de score y plazo remanente.
- Estatus como pagado, en atraso o al corriente.
- Período de corte y clave mensual para particionar.

`MAestro de cuentas.R` construye marcos de viviendas, hogares y personas potenciales; no es por sí mismo un libro contable de cuentas bancarias. El nombre “maestro de cuentas” no debe confundirse con un ledger financiero transaccional.

## Salidas y transporte

Las variantes R pueden guardar Clientes e Historial en Parquet, o publicar lotes JSON en los tópicos `clientes` e `historial_crediticio`. Se añaden metadatos de lote y de envío para trazabilidad básica.

## Brechas de modelado

- Los pagos y saldos siguen reglas simplificadas; no se documenta amortización financiera completa, comisiones, reversos ni conciliación.
- Los identificadores de producto parecen asignarse en el ámbito de cada generación; confirmar que no colisionen entre clientes y lotes.
- El historial simulado debe tener claves naturales/primarias explícitas, orden temporal estable y reglas de reintento idempotentes.
- Distinguir el ciclo de vida del crédito de los movimientos transaccionales requeridos para AML/FT. El historial de pagos no sustituye eventos de depósitos, retiros y transferencias.
