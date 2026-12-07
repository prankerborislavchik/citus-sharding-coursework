"""Public HTTP checks for opening one store independently of the overview."""
import unittest

from fastapi.testclient import TestClient
from shop.api import create_app


class DirectStoreTests(unittest.TestCase):
    def test_health_describes_coordinator_only(self):
        with TestClient(create_app()) as client:
            response = client.get('/api/health')
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.json(), {'status': 'ok', 'scope': 'coordinator'})

    def test_direct_store_has_identity_and_unknown_store_is_explicit(self):
        with TestClient(create_app()) as client:
            store = client.get('/api/stores/1')
            self.assertEqual(store.status_code, 200, store.text)
            self.assertEqual(store.json()['store_id'], 1)
            self.assertTrue(store.json()['name'])
            missing = client.get('/api/stores/2147483647')
            self.assertEqual(missing.status_code, 404)
            self.assertEqual(missing.json()['error']['code'], 'store_not_found')
