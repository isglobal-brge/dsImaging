import sys, tempfile
from pathlib import Path
import numpy as np
import SimpleITK as sitk
sys.path.insert(0,sys.argv[1])
from dsimaging_qc_metrics import segmentation_metrics
with tempfile.TemporaryDirectory() as root:
    def save(name, value, spacing=(2,1,1)):
        image=sitk.GetImageFromArray(value.astype(np.uint8)); image.SetSpacing(spacing)
        path=str(Path(root)/(name+'.nii.gz'));sitk.WriteImage(image,path);return path
    a=np.zeros((5,5,5));a[2,2,2]=1
    b=np.zeros_like(a);b[2,2,3]=1
    pa,pb=save('a',a),save('b',b)
    assert segmentation_metrics(pa,pa)=={'dice':1.,'hd95_mm':0.}
    assert segmentation_metrics(pa,pb)=={'dice':0.,'hd95_mm':2.}
    empty=save('empty',np.zeros_like(a))
    assert segmentation_metrics(empty,empty)=={'dice':1.,'hd95_mm':0.}
    assert np.isnan(segmentation_metrics(pa,empty)['hd95_mm'])
    try: segmentation_metrics(pa,save('wrong',b,(1,1,1)))
    except ValueError: pass
    else: raise AssertionError('grid mismatch accepted')
    filled=save('filled',np.ones_like(a))
    assert segmentation_metrics(filled,filled)=={'dice':1.,'hd95_mm':0.}
print('PASS: Dice, physical HD95, image boundaries, empty masks and mismatched grids')
