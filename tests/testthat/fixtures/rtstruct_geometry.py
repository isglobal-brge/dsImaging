"""Physical-space regressions for RTSTRUCT rasterization (admin dependencies)."""
import sys
import os
from pathlib import Path
from types import SimpleNamespace as NS
import unittest

import numpy as np
import SimpleITK as sitk

sys.path.insert(0, os.environ.get("DSIMAGING_TEST_PYTHON_DIR",
                                str(Path(__file__).resolve().parents[3] / "inst/python")))
from dsimaging_dicom import rtstruct_mask


class Geometry(unittest.TestCase):
    def test_rectangular_rotated_anisotropic_grid(self):
        image = sitk.Image([15, 8, 3], sitk.sitkInt16)
        image.SetSpacing((2.0, 3.0, 4.0))
        image.SetOrigin((31.0, -17.0, 9.0))
        image.SetDirection((0., -1., 0., 1., 0., 0., 0., 0., 1.))
        series = [NS(SOPInstanceUID=str(i)) for i in range(3)]
        points = [image.TransformIndexToPhysicalPoint(index)
                  for index in [(7, 2, 1), (10, 2, 1), (10, 4, 1), (7, 4, 1)]]
        contour = NS(ContourData=np.asarray(points).ravel(),
                     ContourImageSequence=[NS(ReferencedSOPInstanceUID="1")])
        obj = NS(StructureSetROISequence=[NS(ROIName="asymmetric", ROINumber=1)],
                 ROIContourSequence=[NS(ReferencedROINumber=1, ContourSequence=[contour])])
        result = rtstruct_mask(obj, series, image, ["asymmetric"])
        expected = np.zeros((3, 8, 15), np.uint8)
        expected[1, 2:5, 7:11] = 1
        np.testing.assert_array_equal(result, expected)
        # A slice-reference mismatch must not silently project onto the grid.
        contour.ContourImageSequence[0].ReferencedSOPInstanceUID = "2"
        with self.assertRaises(RuntimeError):
            rtstruct_mask(obj, series, image, ["asymmetric"])

    def test_previous_axis_swap_changes_physical_location(self):
        from rt_utils.image_helper import create_empty_slice_mask
        import cv2
        # rt-utils fills OpenCV row/column masks; its Columns/Rows allocation is
        # itself reversed for rectangles, while the old caller swapped again.
        plane = create_empty_slice_mask(NS(Rows=8, Columns=15)).astype(np.uint8)
        cv2.fillPoly(plane, [np.array([[2, 1], [4, 1], [4, 3], [2, 3]])], 1)
        old = np.transpose(plane[:, :, None], (2, 1, 0))
        expected = np.zeros((1, 8, 15), np.uint8)
        expected[0, 1:4, 2:5] = 1
        self.assertEqual(old.shape, expected.shape)
        self.assertFalse(np.array_equal(old, expected))


if __name__ == "__main__":
    unittest.main()
