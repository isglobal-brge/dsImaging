"""Bounded standard-library tests; never installs or loads Torch."""
import csv
import errno
import hashlib
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock
import zipfile

MODULE_ROOT = Path(sys.argv.pop(1))
sys.path.insert(0, str(MODULE_ROOT))
import dsimaging_foundation as fm
import dsimaging_model_bundles as bundles


class FoundationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def case(self, name="private_patient_id", value=1400):
        image = self.root / (name + ".json")
        image.write_text(json.dumps(dict(schema_version=1, modality="CT", shape=[8, 8, 8],
                                        spacing=[1, 1, 1], origin_lps=[0, 0, 0], values=[value] * 512)))
        return dict(image_path=str(image), token="a" * 32, sha256=fm.sha256_file(image),
                    size=image.stat().st_size, seed_lps=[4, 4, 4])

    def test_synthetic_minimisation_network_and_output(self):
        case = self.case()
        archive = self.root / "patches.zip"
        fm.prepare_patches(dict(profile=fm.SYNTHETIC, cases=[case]), archive)
        with zipfile.ZipFile(archive) as source:
            self.assertEqual(set(source.namelist()), {"a" * 32 + ".f32", "manifest.json"})
            manifest = source.read("manifest.json")
            self.assertNotIn(b"private_patient", manifest)
            self.assertNotIn(b"image_path", manifest)
            self.assertNotIn(b"seed_lps", manifest)
            raw = source.read("a" * 32 + ".f32")
            self.assertEqual(len(raw), fm.PATCH_BYTES)
        result = fm.infer(archive, self.root / "output", profile=fm.SYNTHETIC)
        with open(self.root / "output/features.csv") as stream:
            rows = list(csv.DictReader(stream))
        self.assertEqual(len(rows), 1)
        self.assertEqual(len(rows[0]), 4099)
        self.assertGreater(float(rows[0]["risk_score"]), fm.RISK_THRESHOLD)
        self.assertEqual(rows[0]["risk_group"], "1")
        self.assertTrue(result["standin"])
        low = self.case("low", -600)
        features, score = fm.synthetic_network(fm.preprocess_synthetic(low["image_path"], low["seed_lps"]))
        self.assertLess(score, fm.RISK_THRESHOLD)
        self.assertEqual(len(features), 4096)

    def test_parity_modes_bind_different_order_and_normalization(self):
        history = fm.profile_contract(fm.HISTORICAL)
        self.assertIn("spacing_1mm", history["historical_order"][2])
        self.assertEqual(history["historical_order"][3], "clip_-1024_3072_scale_0_1")
        self.assertEqual(history["current_order"][2], "normalize_(HU+1024)/3072_unclipped")
        self.assertNotEqual(fm.profile_sha256(fm.HISTORICAL), fm.profile_sha256(fm.CURRENT))
        self.assertRaises(ValueError, fm.profile_contract, "latest")

    def test_bad_content_seed_roster_and_profile_fail_closed(self):
        case = self.case()
        self.assertRaises(ValueError, fm.preprocess_synthetic, case["image_path"], [999, 4, 4])
        bad = dict(case, sha256="f" * 64)
        self.assertRaises(ValueError, fm.prepare_patches, dict(profile=fm.SYNTHETIC, cases=[bad]), self.root / "bad.zip")
        self.assertRaises(ValueError, fm.prepare_patches, dict(profile=fm.SYNTHETIC, cases=[case, case]), self.root / "dupe.zip")
        archive = self.root / "good.zip"
        fm.prepare_patches(dict(profile=fm.SYNTHETIC, cases=[case]), archive)
        self.assertRaises(ValueError, list, fm.read_patches(archive, fm.HISTORICAL))
        with zipfile.ZipFile(archive, "a") as out:
            out.writestr("../private.txt", "unexpected")
        self.assertRaises(ValueError, list, fm.read_patches(archive, fm.SYNTHETIC))

    def test_bundle_closure_is_not_recipe_mutable(self):
        recipe = json.loads((MODULE_ROOT.parent / "capabilities/recipes/fmcib-pai-ct-v1.json").read_text())
        recipe["download_date"] = "2026-12-03"
        files = bundles._manifest(recipe, "fmcib", "pai-ct-v1")
        self.assertEqual(len(files), 2)
        recipe["files"][0]["sha256"] = "0" * 64
        self.assertRaises(bundles.ModelBundleError, bundles._manifest, recipe, "fmcib", "pai-ct-v1")

    def test_worker_bundle_staging_supports_separate_mounts(self):
        source = self.root / "staged-checkpoint"
        source.write_bytes(b"bounded-test-checkpoint")
        target = self.root / "bundle-checkpoint"
        with mock.patch.object(fm.os, "link", side_effect=OSError(errno.EXDEV, "different device")):
            fm.stage_bundle_file(source, target)
        self.assertEqual(source.read_bytes(), target.read_bytes())
        with mock.patch.object(fm.os, "link", side_effect=OSError(errno.EACCES, "permission denied")):
            self.assertRaises(OSError, fm.stage_bundle_file, source, self.root / "forbidden")


unittest.main()
