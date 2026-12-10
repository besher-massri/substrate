# Copyright 2026 The Agent Substrate Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Unit tests for cold_actors.py."""

import os
import subprocess
import unittest
from unittest import mock

import cold_actors


class ColdActorsTest(unittest.TestCase):
    def test_participating_actors_respects_actors_per_user_and_hot_actor_prob(self):
        self.assertEqual(cold_actors.participating_actors({"users": 1000}), 1000)
        self.assertEqual(
            cold_actors.participating_actors({"users": 1000, "flags": ["--actors-per-user", "10"]}),
            10000,
        )
        self.assertEqual(
            cold_actors.participating_actors(
                {"users": 1000, "flags": ["--actors-per-user=10", "--hot-actor-prob=0.8"]}
            ),
            1000,
        )

    def test_prepopulate_noop_when_env_unset(self):
        with (
            mock.patch.dict(os.environ, {}, clear=False),
            mock.patch("cold_actors._run_seed_job") as seed,
            mock.patch("cold_actors.actortemplates.build_kubectl_ate") as build_cli,
        ):
            os.environ.pop("ENVELOPE_N_REG", None)
            cold_actors.prepopulate({"users": 100})
            seed.assert_not_called()
            build_cli.assert_not_called()

    def test_prepopulate_drops_and_restores_fks_even_on_seed_failure(self):
        psql_calls = []

        def fake_psql(sql, *, check=True):
            psql_calls.append(sql)
            return subprocess.CompletedProcess([], 0, stdout="", stderr="")

        with (
            mock.patch.dict(os.environ, {"ENVELOPE_N_REG": "1000"}, clear=False),
            mock.patch("cold_actors.actortemplates.build_kubectl_ate", return_value="/tmp/kubectl-ate"),
            mock.patch("cold_actors.actortemplates._run_unless"),
            mock.patch("cold_actors._has_bundled_postgres", return_value=True),
            mock.patch("cold_actors._psql", side_effect=fake_psql),
            mock.patch("cold_actors._run_seed_job", side_effect=RuntimeError("boom")),
        ):
            with self.assertRaisesRegex(RuntimeError, "boom"):
                cold_actors.prepopulate({"users": 200})

        self.assertEqual(len(psql_calls), 2)
        self.assertIn("DROP CONSTRAINT IF EXISTS actors_atespace_fkey", psql_calls[0])
        self.assertIn("ADD CONSTRAINT actors_atespace_fkey", psql_calls[1])


if __name__ == "__main__":
    unittest.main()
