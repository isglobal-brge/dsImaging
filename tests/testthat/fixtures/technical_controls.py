"""Independent numerical and adverse-geometry checks for administrator controls."""
import importlib.util
import os
from pathlib import Path
import tempfile
import unittest

import numpy as np
import pydicom
from pydicom.dataset import FileDataset, FileMetaDataset, Dataset
from pydicom.sequence import Sequence
from pydicom.uid import ExplicitVRLittleEndian, CTImageStorage, SegmentationStorage, generate_uid
import SimpleITK as sitk

ROOT = Path(__file__).resolve().parents[3]
SPEC = importlib.util.spec_from_file_location("controls", os.environ.get("DSIMAGING_TEST_CONTROLS",
    str(ROOT / "inst/admin/segmentation-eval/technical_controls.py")))
C = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(C)


def item(**kwargs):
    result = Dataset()
    for key, value in kwargs.items():
        setattr(result, key, value)
    return result


def fixture(root):
    """Oblique CT, reverse-ordered SEG frames, and deliberately different FoR."""
    ct_dir, seg_dir = root / "ct", root / "seg"
    ct_dir.mkdir(); seg_dir.mkdir()
    study, ct_series, frame_uid = generate_uid(), generate_uid(), generate_uid()
    iop = [2**-.5, 2**-.5, 0, -2**-.5, 2**-.5, 0]
    ct = []
    for z in range(3):
        meta = FileMetaDataset(); meta.TransferSyntaxUID = ExplicitVRLittleEndian
        meta.MediaStorageSOPClassUID = CTImageStorage; meta.MediaStorageSOPInstanceUID = generate_uid()
        ds = FileDataset(str(ct_dir / f"{z}.dcm"), {}, file_meta=meta, preamble=b"\0" * 128)
        ds.SOPClassUID = CTImageStorage; ds.SOPInstanceUID = meta.MediaStorageSOPInstanceUID
        ds.PatientID = "synthetic"; ds.StudyInstanceUID = study; ds.SeriesInstanceUID = ct_series
        ds.FrameOfReferenceUID = frame_uid; ds.Modality = "CT"; ds.SeriesNumber = 3
        ds.ImageOrientationPatient = iop; ds.ImagePositionPatient = [4, 5, 6 + z*3]
        ds.PixelSpacing = [2, 1.5]; ds.SliceThickness = 3
        ds.ConvolutionKernel = "LUNG"; ds.AcquisitionTime = "100000"; ds.AcquisitionDate = "20000101"
        ds.Rows = 7; ds.Columns = 8; ds.SamplesPerPixel = 1; ds.PhotometricInterpretation = "MONOCHROME2"
        ds.BitsAllocated = 16; ds.BitsStored = 16; ds.HighBit = 15; ds.PixelRepresentation = 1
        ds.RescaleIntercept = -1000; ds.RescaleSlope = 2
        ds.PixelData = np.full((7, 8), 500 + z, dtype=np.int16).tobytes()
        ds.save_as(ds.filename, enforce_file_format=True); ct.append(ds)
    meta = FileMetaDataset(); meta.TransferSyntaxUID = ExplicitVRLittleEndian
    meta.MediaStorageSOPClassUID = SegmentationStorage; meta.MediaStorageSOPInstanceUID = generate_uid()
    seg = FileDataset(str(seg_dir / "seg.dcm"), {}, file_meta=meta, preamble=b"\0"*128)
    seg.SOPClassUID = SegmentationStorage; seg.SOPInstanceUID = meta.MediaStorageSOPInstanceUID
    seg.PatientID = "synthetic"; seg.StudyInstanceUID = study; seg.SeriesInstanceUID = generate_uid()
    seg.FrameOfReferenceUID = generate_uid(); seg.Modality = "SEG"; seg.SegmentationType = "BINARY"
    seg.SegmentSequence = Sequence([item(SegmentNumber=1, SegmentLabel="target")])
    seg.ReferencedSeriesSequence = Sequence([item(SeriesInstanceUID=ct_series)])
    shared = item(PlaneOrientationSequence=Sequence([item(ImageOrientationPatient=iop)]),
                  PixelMeasuresSequence=Sequence([item(PixelSpacing=[2, 1.5], SliceThickness=3)]))
    seg.SharedFunctionalGroupsSequence = Sequence([shared])
    masks, frames = [], []
    for z in (2, 0, 1):
        mask = np.zeros((7, 8), np.uint8); mask[1:4, 2:5] = 1; mask[z, 0] = 1
        masks.append(mask)
        frames.append(item(SegmentIdentificationSequence=Sequence([item(ReferencedSegmentNumber=1)]),
            DerivationImageSequence=Sequence([item(SourceImageSequence=Sequence([
                item(ReferencedSOPInstanceUID=ct[z].SOPInstanceUID)]))]),
            PlanePositionSequence=Sequence([item(ImagePositionPatient=ct[z].ImagePositionPatient)])))
    seg.PerFrameFunctionalGroupsSequence = Sequence(frames)
    seg.NumberOfFrames = 3; seg.Rows = 7; seg.Columns = 8; seg.SamplesPerPixel = 1
    seg.PhotometricInterpretation = "MONOCHROME2"; seg.BitsAllocated = 1; seg.BitsStored = 1
    seg.HighBit = 0; seg.PixelRepresentation = 0
    payload = np.packbits(np.array(masks).ravel(), bitorder="little").tobytes()
    seg.PixelData = payload + b"\0"*(len(payload) % 2)
    seg.save_as(seg.filename, enforce_file_format=True)
    return ct_dir, seg_dir, seg


class Controls(unittest.TestCase):
    def test_workbook_precision_is_not_raw_equality(self):
        self.assertEqual(C.workbook_difference(2.15, 2.148648648), 0)
        self.assertEqual(C.workbook_difference(2.15, 2.161), .01)
        self.assertEqual(C.workbook_difference(-.355, -.354620481), 0)
        self.assertEqual(C.workbook_difference(556, 560.4), 4)

    def test_declared_ccc_and_icc(self):
        observed = C.paired_statistics([1, 2, 3], [2, 3, 4])
        # Independent ANOVA: MSsubject=2, MSoccasion=1.5, MSerror=0.
        self.assertAlmostEqual(observed["ccc"], 4/7)
        self.assertAlmostEqual(observed["icc_a1"], 2/3)
        self.assertEqual(observed["mean_difference"], 1)
        self.assertEqual(C.paired_statistics([1, 2, 3], [1, 2, 3])["icc_a1"], 1)
        self.assertEqual(C.paired_statistics([1], [2])["status"], "insufficient_pairs")
        self.assertEqual(C.paired_statistics([1, 1], [1, 1])["status"], "degenerate")
        self.assertEqual(C.paired_statistics([1, np.nan, 3], [1, 2, 3])["n_pairs"], 2)

    def test_sop_placement_and_explicit_uid_exception(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp); ct, seg, _ = fixture(root)
            with self.assertRaisesRegex(ValueError, "FrameOfReferenceUID"):
                C.convert_ct_seg(ct, seg, root / "strict", "synthetic")
            image, mask, audit = C.convert_ct_seg(ct, seg, root / "out", "synthetic", allow_frame_uid_mismatch=True)
            values = sitk.GetArrayFromImage(sitk.ReadImage(str(image)))
            labels = sitk.GetArrayFromImage(sitk.ReadImage(str(mask)))
            np.testing.assert_array_equal(values[:, 0, 0], [0, 2, 4])
            self.assertTrue(all(labels[z, z, 0] == 1 for z in range(3)))
            self.assertEqual(audit["foreground_voxels"], 30)
            self.assertTrue(audit["frame_uid_mismatch"])

    def test_geometry_exception_does_not_ignore_physical_mismatch(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp); ct, seg_dir, seg = fixture(root)
            seg.PerFrameFunctionalGroupsSequence[0].PlanePositionSequence[0].ImagePositionPatient[2] += 1
            seg.save_as(seg.filename, enforce_file_format=True)
            with self.assertRaisesRegex(ValueError, "physical geometry"):
                C.convert_ct_seg(ct, seg_dir, root / "out", "synthetic", allow_frame_uid_mismatch=True)


if __name__ == "__main__":
    unittest.main()
