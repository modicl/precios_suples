"""
step7b_purge_vercel_cache.py — Invalida la caché CDN de Vercel tras cargar precios.

El front guarda 3 días las fichas, marcas y categorías, con la etiqueta "catalog".
Va después de step7 (vistas refrescadas). "Invalidate" sirve una vez la versión
anterior y la renueva en segundo plano.

Variables de entorno:
  VERCEL_PURGE_TOKEN  — token de Vercel limitado al proyecto del front
  VERCEL_PROJECT_ID   — ID o nombre de ese proyecto
  VERCEL_TEAM_ID      — solo si el token no es de alcance equipo o proyecto

Nunca aborta el pipeline: si falta una variable o Vercel falla, avisa y termina
con exit 0 (las páginas se renuevan solas al vencer los 3 días).
"""

import os

import requests
from dotenv import load_dotenv

PURGE_URL = "https://api.vercel.com/v1/edge-cache/invalidate-by-tags"
CACHE_TAG = "catalog"


def purge() -> bool:
    token = os.environ.get("VERCEL_PURGE_TOKEN", "").strip()
    project = os.environ.get("VERCEL_PROJECT_ID", "").strip()
    if not token or not project:
        print("[step7b] VERCEL_PURGE_TOKEN o VERCEL_PROJECT_ID no configuradas. Caché sin purgar.")
        return False

    params = {"projectIdOrName": project}
    team = os.environ.get("VERCEL_TEAM_ID", "").strip()
    if team:
        params["teamId"] = team

    try:
        response = requests.post(
            PURGE_URL,
            params=params,
            headers={"Authorization": f"Bearer {token}"},
            json={"tags": [CACHE_TAG], "target": "production"},
            timeout=30,
        )
        response.raise_for_status()
    except requests.RequestException as error:
        print(f"[step7b] [WARN] No se pudo purgar la caché de Vercel: {error}")
        return False

    print("[step7b] OK — caché de Vercel invalidada")
    return True


if __name__ == "__main__":
    load_dotenv()
    purge()
