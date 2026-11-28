"""The refresh brief names a commit subject the worker accepts (2026-11-11).

The worker's delivery integrity check refuses a commit subject over 120 characters; with no subject in the brief the
author wrote "merge train: refresh onto deploy/integrate-20261017 (974448f0); keep keyword ..." and every refresh failed
delivery_integrity_check_failed.
"""

import unittest

from hive.cp import live_mergetrain


class RefreshSubjectTests(unittest.TestCase):
    def test_the_brief_names_one_short_subject(self):
        spec = live_mergetrain.refresh_spec(
            repo="graeae-hive",
            branch="hv/x",
            target="deploy/integrate-20261017",
            target_tip="974448f0f88e79dd8d70371ee693d022699a998c",
            job_id="j1",
        )
        subject = live_mergetrain.refresh_subject("deploy/integrate-20261017", "974448f0f88e79dd")
        self.assertIn("exactly this subject line", spec["description"])
        self.assertTrue(spec["description"].endswith(subject))
        self.assertEqual(subject, "Merge deploy/integrate-20261017 (974448f0) into the branch")
        self.assertLessEqual(len(subject), 120)

    def test_a_very_long_target_still_fits(self):
        subject = live_mergetrain.refresh_subject("release/" + "x" * 200, "abcdef0123456789")
        self.assertEqual(subject, "Merge abcdef01 into the branch")
        self.assertLessEqual(len(subject), live_mergetrain.REFRESH_SUBJECT_MAX)


if __name__ == "__main__":
    unittest.main()
