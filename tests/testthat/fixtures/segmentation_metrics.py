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
    for size in (1, 2):
        tiny = save('tiny'+str(size), np.ones((size,size,size)))
        assert segmentation_metrics(tiny,tiny)=={'dice':1.,'hd95_mm':0.}
    labels = a.copy(); labels[1, 1, 1] = 2
    reference = a.copy(); reference[1, 1, 1] = 7
    pl, pr = save('labels', labels), save('reference_labels', reference)
    mapping = {'right': {'prediction': 1, 'reference': 1},
               'left': {'prediction': [2], 'reference': [7]},
               'unlabelled': {'prediction': 3, 'reference': 8}}
    result = segmentation_metrics(pl, pr, mapping, hd95='max_directed')
    assert result['dice_right'] == result['dice_left'] == result['dice'] == 1
    assert result['reference_present_unlabelled'] == 0
    assert np.isnan(result['dice_unlabelled']) and result['n_reference_organs'] == 2
    assert np.isnan(segmentation_metrics(pl, pr, mapping, aggregate='complete')['dice'])
    assert segmentation_metrics(pl, pr, mapping, absent_reference='empty')['dice_unlabelled'] == 1
    try: segmentation_metrics(pl, pr, mapping, absent_reference='error')
    except ValueError: pass
    else: raise AssertionError('missing reference accepted under error policy')
    # Equal binary unions conceal swapped organ labels; labelled scores must not.
    swapped = labels.copy(); swapped[labels == 1] = 2; swapped[labels == 2] = 1
    ps = save('swapped', swapped)
    assert segmentation_metrics(pl, ps)['dice'] == 1
    assert segmentation_metrics(pl, ps, {'lung': {'prediction': 1, 'reference': 1}})['dice'] == 0
    line = np.zeros((5,5,7)); line[2,2,1:5] = 1
    point = np.zeros_like(line); point[2,2,1] = 1
    lp, pp = save('line',line), save('point',point)
    assert np.isclose(segmentation_metrics(lp, pp, hd95='pooled')['hd95_mm'], 5.6)
    assert np.isclose(segmentation_metrics(lp, pp, hd95='max_directed')['hd95_mm'], 5.7)
    overlap = np.zeros_like(a); overlap[1,1,1] = 1; overlap[2,2,2] = 3
    bit_prediction = np.zeros_like(a); bit_prediction[1,1,1] = 5; bit_prediction[2,2,2] = 5
    assert segmentation_metrics(save('bit_pred',bit_prediction), save('overlap',overlap),
        {'organ': {'prediction': 5, 'reference_bit': 1}})['dice_organ'] == 1
    for invalid in (-1., float(2**63)):
        invalid_image = sitk.GetImageFromArray(np.full(a.shape, invalid))
        invalid_image.SetSpacing((2,1,1))
        invalid_path = str(Path(root)/'invalid_bits.nii.gz')
        sitk.WriteImage(invalid_image, invalid_path)
        try: segmentation_metrics(pa, invalid_path,
            {'organ': {'prediction': 1, 'reference_bit': 1}})
        except ValueError: pass
        else: raise AssertionError('invalid bit-encoded values accepted')
print('PASS: Dice, physical HD95, image boundaries, empty masks and mismatched grids')
