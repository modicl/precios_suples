# Step 7b — Purga de caché en Vercel

`local_processing_testing/step7b_purge_vercel_cache.py`, después del refresco de vistas y antes de las notificaciones. Parte del [[Flujo de Datos]].

## Por qué
Neon (plan gratis) se agotaba porque los rastreadores pedían fichas sin parar. El front ahora guarda 3 días en la CDN las fichas, marcas y categorías, con la cabecera `Vercel-Cache-Tag: catalog`. Sin purga, los precios podrían verse atrasados hasta 3 días.

## Cómo
`POST https://api.vercel.com/v1/edge-cache/invalidate-by-tags` con `{"tags": ["catalog"], "target": "production"}`.

## Configuración (`.env`, y Secret Manager si se usa el job de Cloud Run)
- `VERCEL_PURGE_TOKEN`: token limitado al proyecto del front.
- `VERCEL_PROJECT_ID`: ID o nombre del proyecto.

No aborta el pipeline: si falta una variable o la API falla, avisa y sigue.

## Límite conocido
El backend guarda respuestas en memoria 10 minutos. Una ficha pedida justo antes de la carga puede volver a la CDN con el precio anterior.
