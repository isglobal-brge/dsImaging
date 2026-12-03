#!/usr/bin/env python3
"""LungMask inference runner for dsImaging.

Produces lung/lobe segmentation masks from CT images.
Models: R231, LTRCLobes, LTRCLobes_R231, R231CovidWeb
"""
import argparse, json, os, sys

from dsimaging_model_bundles import (
    ModelBundleError, bundle_path, prepare_inference, disable_provider_downloads,
)

from dsimaging_utils import (
    IMAGE_EXTS,
    cfg,
    cfg_bool,
    cfg_int,
    mapped_sample_files,
    package_versions,
    sample_token,
    validate_input_file,
    write_collection_output_manifest,
)


def find_images():
    return mapped_sample_files(
        cfg("image_asset", "images"), "images",
        artifact_types=("image_root",), extensions=IMAGE_EXTS,
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--model", default="R231")
    parser.add_argument("--image", default=None,
                        help="Single image path (single-image mode)")
    parser.add_argument("--sample-id", default=None,
                        help="Sample identifier (single-image mode)")
    parser.add_argument("--force-cpu", action=argparse.BooleanOptionalAction, default=None)
    parser.add_argument("--batch-size", type=int, default=None)
    parser.add_argument("--volume-postprocessing", action=argparse.BooleanOptionalAction, default=None)
    parser.add_argument("--tqdm-disable", action=argparse.BooleanOptionalAction, default=None)
    args = parser.parse_args()

    args.model = cfg("model_name", args.model)
    options = {
        "force_cpu": cfg_bool("force_cpu", False) if args.force_cpu is None else args.force_cpu,
        "batch_size": cfg_int("batch_size", 20) if args.batch_size is None else args.batch_size,
        "volume_postprocessing": cfg_bool("volume_postprocessing", True)
            if args.volume_postprocessing is None else args.volume_postprocessing,
        "tqdm_disable": cfg_bool("tqdm_disable", False)
            if args.tqdm_disable is None else args.tqdm_disable,
    }
    if options["batch_size"] < 1:
        parser.error("batch_size must be positive")
    print("LungMask inference")
    print(f"  Model: {args.model}")

    # Read the installed request context (legacy standalone CLI remains supported).
    image = args.image or cfg("image")
    sample_id = getattr(args, "sample_id", None) or cfg("sample_id")

    collection_mode = not bool(image)
    if image:
        if not sample_id:
            print("ERROR: Single-image mode requires sample_id", file=sys.stderr)
            sys.exit(1)
        try:
            validate_input_file(image, IMAGE_EXTS)
        except RuntimeError:
            print("ERROR: Admitted imaging inputs are unavailable", file=sys.stderr)
            sys.exit(1)
        sid = sample_id
        images = [(image, sid)]
        print("  Single-image mode")
    else:
        try:
            images = find_images()
        except RuntimeError:
            print("ERROR: Admitted imaging inputs are unavailable", file=sys.stderr)
            sys.exit(1)

    print(f"  Found {len(images)} images")
    os.makedirs(args.output, exist_ok=True)

    try:
        bundle = prepare_inference("lungmask", args.model)
    except ModelBundleError as exc:
        print("ERROR: Model bundle unavailable: " + str(exc), file=sys.stderr)
        sys.exit(1)
    import SimpleITK as sitk
    from lungmask import LMInferer
    disable_provider_downloads(bundle)
    runtime = bundle["manifest"]["runtime"]
    model_args = {"modelpath": bundle_path(bundle, runtime["model_path"])}
    if args.model == "LTRCLobes_R231":
        model_args.update(modelname="LTRCLobes", fillmodel="R231",
                          fillmodel_path=bundle_path(bundle, runtime["fillmodel_path"]))
    else:
        model_args["modelname"] = args.model
    inferer = LMInferer(**model_args, **options)
    results = []
    output_samples = {}
    for img_path, sample_id in images:
        try:
            print("  Segmenting admitted image")
            image = sitk.ReadImage(img_path)
            mask = inferer.apply(image)
            # Save mask as NIfTI
            mask_sitk = sitk.GetImageFromArray(mask)
            mask_sitk.CopyInformation(image)
            out_path = os.path.join(
                args.output, f"{sample_token(sample_id)}_lungmask.nii.gz"
            )
            sitk.WriteImage(mask_sitk, out_path)
            results.append({
                "sample_id": sample_id, "status": "done",
                "primary_mask": out_path,
            })
            output_samples[sample_id] = {
                "primary": out_path, "files": [out_path]
            }
        except Exception as e:
            print("  FAILED: admitted image segmentation failed", file=sys.stderr)
            results.append({"sample_id": sample_id, "status": "failed", "error": str(e)})

    summary = {"n_total": len(images), "n_done": sum(1 for r in results if r["status"] == "done"),
               "n_failed": sum(1 for r in results if r["status"] == "failed"), "model": args.model,
               "inference_options": options,
               "model_bundle_manifest_sha256": bundle["manifest_sha256"],
               "versions": package_versions(["lungmask", "SimpleITK", "numpy", "torch"])}
    with open(os.path.join(args.output, "segmentation_summary.json"), "w") as f:
        json.dump(summary, f, indent=2)

    # Write seg_manifest.json
    seg_manifest = {"provider": "lungmask", "model": args.model,
                    "model_bundle_manifest_sha256": bundle["manifest_sha256"], "samples": {}}
    for r in results:
        sid = r["sample_id"]
        if r["status"] == "done":
            mask_path = r["primary_mask"]
            seg_manifest["samples"][sid] = {
                "sample_id": sid,
                "primary_mask": mask_path,
                "mask_files": [mask_path],
                "status": "done"
            }
    with open(os.path.join(args.output, "seg_manifest.json"), "w") as f:
        json.dump(seg_manifest, f, indent=2)

    print(f"  Done: {summary['n_done']}/{summary['n_total']}")
    if summary["n_failed"]:
        sys.exit(1)
    if collection_mode:
        write_collection_output_manifest(args.output, "mask_root", output_samples)


if __name__ == "__main__":
    main()
