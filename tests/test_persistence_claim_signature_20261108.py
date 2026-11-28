"""Every persistence backend must accept the abstract claim_job signature.

The GPU role-slot pool cap adds ``pool_cap``/``pool_models`` to the claim path.
A backend that overrides ``claim_job`` without them would raise TypeError on
every claim, which is a fleet-wide outage: the caller would get an exception
for every POST /v1/jobs/next. This test fails CI for that class of break
before it ships.
"""

from __future__ import annotations

import inspect
import unittest

from hive.persistence.base import HiveMindRepository
from hive.persistence.db2 import Db2HiveRepository
from hive.persistence.mysql import MySqlHiveRepository
from hive.persistence.oracle import OracleHiveRepository
from hive.persistence.postgres import PostgresHiveRepository
from hive.persistence.sqlite import SqliteHiveRepository

BACKENDS = (
    SqliteHiveRepository,
    OracleHiveRepository,
    PostgresHiveRepository,
    MySqlHiveRepository,
    Db2HiveRepository,
)


class ClaimJobSignatureTests(unittest.TestCase):
    def test_every_backend_claim_job_accepts_the_abstract_parameters(self):
        base = list(inspect.signature(HiveMindRepository.claim_job).parameters)
        for cls in BACKENDS:
            with self.subTest(backend=cls.__name__):
                params = list(inspect.signature(cls.claim_job).parameters)
                self.assertEqual(params, base, f"{cls.__name__}.claim_job drifted from the ABC")

    def test_pool_cap_is_declared_on_the_abstract_and_only_proven_backends_are_atomic(self):
        base = inspect.signature(HiveMindRepository.claim_job).parameters
        self.assertIn("pool_cap", base)
        self.assertIn("pool_models", base)
        self.assertFalse(HiveMindRepository.supports_atomic_pool_cap)
        self.assertTrue(SqliteHiveRepository.supports_atomic_pool_cap)
        # Oracle serialises on the pool lock row created by its migrations.
        self.assertTrue(OracleHiveRepository.supports_atomic_pool_cap)
        # Postgres serialises on a transaction-scoped advisory lock; proven by the contract test
        # test_concurrent_pooled_claims_never_exceed_the_pool_cap (6 racing claims, cap 2: exactly 2 win;
        # 6 of 6 won with the lock removed).
        self.assertTrue(PostgresHiveRepository.supports_atomic_pool_cap)
        for cls in (MySqlHiveRepository, Db2HiveRepository):
            with self.subTest(backend=cls.__name__):
                self.assertFalse(
                    cls.supports_atomic_pool_cap,
                    f"{cls.__name__} must not advertise the sqlite atomic form until its own is proven",
                )

    def test_signature_parameters_have_the_same_default_for_pool_cap(self):
        for name in ("pool_cap", "pool_models"):
            base = inspect.signature(HiveMindRepository.claim_job).parameters[name].default
            for cls in BACKENDS:
                with self.subTest(backend=cls.__name__, param=name):
                    default = inspect.signature(cls.claim_job).parameters[name].default
                    self.assertEqual(default, base)


if __name__ == "__main__":
    unittest.main()
