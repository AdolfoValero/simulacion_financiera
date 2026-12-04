# 7. Inferencia y publicación de resultados

## Propósito

Exponer inferencias de riesgo o scoring mediante un servicio y conservar resultados para consulta y monitoreo.

## Lo que existe

`entorno_produccion/Dockerfile` instala FastAPI, Uvicorn, ONNX Runtime, scikit-learn, Polars y Delta Lake, y arranca Uvicorn con `main:app` en el puerto 8000. El Compose monta datos en `/app/data`.

Hay prototipos de scoring y ML en `scripts/python/`, pero el Compose construye la imagen usando `entorno_produccion` como contexto. En ese contexto no se observó un `main.py` ni instrucciones `COPY` del código de aplicación. Por ello, el comando de arranque declarado no queda respaldado por el contenido revisado y no se puede considerar verificada la API.

## Flujo objetivo

```text
Modelo y datos de entrada → API de inferencia → resultado/alerta versionada
                                            ├→ almacenamiento analítico
                                            └→ métricas y revisión en dashboard
```

Una implementación debería definir contrato de entrada/salida, autenticación, validación de esquema, versionado del modelo, trazabilidad de cada inferencia, límites de acceso y manejo de errores. Debe incluir pruebas unitarias e integración y healthcheck.

## Estado

La imagen de producción está preparada a nivel de dependencias, pero no se encontró una aplicación de API implementada dentro de su contexto Docker. Tampoco se confirmó exportación y carga de un modelo reproducible. La inferencia queda como fase planeada/prototipo hasta añadir y probar esos artefactos.
