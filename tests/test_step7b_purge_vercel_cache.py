"""
Tests de step7b: purga de la caché de Vercel tras cargar precios.

Ejecutar desde la raíz del proyecto:
    python -m unittest discover -s tests -v
"""
import os
import sys
import unittest
from unittest import mock

import requests

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "local_processing_testing")))
import step7b_purge_vercel_cache as step  # noqa: E402

ENV = {"VERCEL_PURGE_TOKEN": "token-de-prueba", "VERCEL_PROJECT_ID": "proyecto-de-prueba"}


class PurgeTest(unittest.TestCase):
    def test_sin_variables_no_llama_a_vercel(self):
        with mock.patch.dict(os.environ, {}, clear=True), mock.patch.object(step.requests, "post") as post:
            self.assertFalse(step.purge())
        post.assert_not_called()

    def test_invalida_la_etiqueta_del_catalogo_en_produccion(self):
        with mock.patch.dict(os.environ, ENV, clear=True), mock.patch.object(step.requests, "post") as post:
            self.assertTrue(step.purge())
        post.assert_called_once_with(
            "https://api.vercel.com/v1/edge-cache/invalidate-by-tags",
            params={"projectIdOrName": "proyecto-de-prueba"},
            headers={"Authorization": "Bearer token-de-prueba"},
            json={"tags": ["catalog"], "target": "production"},
            timeout=30,
        )

    def test_un_error_de_vercel_no_corta_el_pipeline(self):
        with mock.patch.dict(os.environ, ENV, clear=True), mock.patch.object(
            step.requests, "post", side_effect=requests.ConnectionError("sin red")
        ):
            self.assertFalse(step.purge())


if __name__ == "__main__":
    unittest.main()
