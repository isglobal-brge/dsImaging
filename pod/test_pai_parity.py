"""Small offline regressions; run with the pinned CPU Python, no checkpoint."""
import copy
import json
from pathlib import Path
import sys
import tempfile
import unittest

PACKAGE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PACKAGE / "inst/python"))
import dsimaging_foundation as fm
from provision_pai import validate_inventory
from run_pai_parity import profile_results


class ParityContracts(unittest.TestCase):
    def test_complete_wheel_pins_and_missing_size_regression(self):
        inventory = json.loads((PACKAGE / "inst/capabilities/locks/foundation-pai-cpu.json").read_text())
        validate_inventory(inventory)
        damaged = copy.deepcopy(inventory)
        torch = next(x for x in damaged["packages"] if x["name"] == "torch")
        self.assertEqual(torch["artifacts"][0].pop("size"), 174729454)
        with self.assertRaisesRegex(ValueError, "wheel size: torch"):
            validate_inventory(damaged)

    def test_profiles_match_artifacts_and_preserve_existing_identities(self):
        for profile in fm.PROFILES:
            artifact = json.loads((PACKAGE / "inst/foundation-profiles" / (profile + ".json")).read_text())
            self.assertEqual(artifact.pop("preprocessing_sha256"), fm.profile_sha256(profile))
            self.assertEqual(artifact.pop("model_content_sha256"), fm.model_content_sha256(profile))
            self.assertEqual(artifact, fm.profile_contract(profile))
        self.assertEqual(fm.profile_sha256(fm.HISTORICAL),
                         "7a494730e1dc7263efb34d7e0bab53fc283dad8790f888a36e1ea53dc2ee54d1")
        self.assertEqual(fm.profile_sha256(fm.CURRENT),
                         "883e4508b66e0d053198faf5497c2251ed6d98e81c7f5f5d4942e8fd6e60dc5d")

    def test_each_selected_profile_controls_its_own_gate(self):
        self.assertEqual(profile_results([dict(profile=fm.CURRENT, features_pass=True, risk_pass=True)]),
                         {fm.CURRENT: True})
        cases = [dict(profile=fm.RESEARCH, features_pass=True, risk_pass=True),
                 dict(profile=fm.RESEARCH, features_pass=True, risk_pass=False),
                 dict(profile=fm.HISTORICAL, features_pass=False, risk_pass=True)]
        self.assertEqual(profile_results(cases), {fm.RESEARCH: False, fm.HISTORICAL: False})


class ResearchGeometry(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import torch
        import SimpleITK as sitk
        torch.set_num_threads(2)
        sitk.ProcessObject.SetGlobalDefaultNumberOfThreads(2)

    def test_physical_linear_ramp_in_ras_storage_has_lps_patch_order(self):
        import numpy as np
        import SimpleITK as sitk
        # Analytic HU field in world coordinates, not another resampling implementation.
        z, y, x = np.indices((64, 96, 96), dtype=np.float64)
        values = 2 * (100 - x * 1.3) + 3 * (70 - y * 1.1) - 5 * (-80 + z * 2.1)
        image = sitk.GetImageFromArray(values.astype(np.float32))
        image.SetSpacing((1.3, 1.1, 2.1))
        image.SetOrigin((100, 70, -80))
        image.SetDirection((-1., 0., 0., 0., -1., 0., 0., 0., 1.))
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "ramp.nrrd"
            sitk.WriteImage(image, str(path))
            patch = np.frombuffer(fm.preprocess_real(path, (37.4, 17.3, -12.6)), dtype="<f4").reshape(fm.PATCH_SHAPE)
        # Native continuous centre (62.6,52.7,67.4) truncates to (62,52,67).
        # After flipping the first two axes, the first voxel is LPS (14,-6,-38).
        z, y, x = np.indices((50, 50, 50), dtype=np.float32)
        expected = (2 * (14 + x) + 3 * (-6 + y) - 5 * (-38 + z) + 1024) / 3072
        np.testing.assert_allclose(patch[0], expected, atol=1e-7, rtol=0)

    def test_integer_storage_does_not_quantize_interpolation(self):
        import numpy as np
        import SimpleITK as sitk
        z, y, x = np.indices((64, 64, 64))
        image = sitk.GetImageFromArray((x + 3*y + 5*z - 1000).astype(np.int16))
        image.SetSpacing((1.3, 1.3, 1.3))
        with tempfile.TemporaryDirectory() as temporary:
            integer = Path(temporary) / "integer.nrrd"
            floating = Path(temporary) / "floating.nrrd"
            sitk.WriteImage(image, str(integer))
            sitk.WriteImage(sitk.Cast(image, sitk.sitkFloat32), str(floating))
            a = fm.preprocess_real(integer, (40.5, 40.5, 40.5))
            b = fm.preprocess_real(floating, (40.5, 40.5, 40.5))
        self.assertEqual(a, b)

    def test_boundary_padding_is_raw_hu_before_normalization(self):
        import numpy as np
        import SimpleITK as sitk
        image = sitk.GetImageFromArray(np.full((10, 10, 10), -1024, dtype=np.float32))
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "air.nrrd"
            sitk.WriteImage(image, str(path))
            patch = np.frombuffer(fm.preprocess_real(path, (5, 5, 5)), dtype="<f4").reshape(fm.PATCH_SHAPE)
        expected = np.full(fm.PATCH_SHAPE, 1/3, dtype=np.float32)
        expected[:, 20:30, 20:30, 20:30] = 0
        np.testing.assert_array_equal(patch, expected)


if __name__ == "__main__":
    unittest.main()
