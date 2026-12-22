import argparse
import logging
import re
from dataclasses import dataclass
from pathlib import Path
from time import perf_counter

import cv2
import numpy as np
import tritonclient.http as httpclient


DEFAULT_TRITON_URL = "localhost:8100"
DEFAULT_MODEL_REPOSITORY = Path(__file__).resolve().parents[1] / "model_repository"
DEFAULT_MIN_INPUT_SIZE = 256
MODEL_TENSOR_NAMES = {
    "image_scale_l_x2": ("x", "OUTPUT__0"),
    "image_scale_l_x4": ("input", "output"),
}


@dataclass(frozen=True)
class PreprocessInfo:
    content_height: int
    content_width: int
    input_height: int
    input_width: int


def configure_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Send an image to Triton and save the super-resolved result next to the source image.",
    )
    parser.add_argument(
        "image",
        type=Path,
        help="Path to the source image.",
    )
    parser.add_argument(
        "model",
        choices=("image_scale_l_x2", "image_scale_l_x4"),
        help="Triton model name.",
    )
    parser.add_argument(
        "--url",
        default=DEFAULT_TRITON_URL,
        help=f"Triton HTTP endpoint. Default: {DEFAULT_TRITON_URL}",
    )
    parser.add_argument(
        "--model-version",
        default="1",
        help="Triton model version. Default: 1",
    )
    parser.add_argument(
        "--model-repository",
        type=Path,
        default=DEFAULT_MODEL_REPOSITORY,
        help=f"Local model repository path. Default: {DEFAULT_MODEL_REPOSITORY}",
    )
    parser.add_argument(
        "--crop-multiple",
        type=int,
        default=16,
        help="Crop image height/width to this multiple before inference when it is not padded. Default: 16",
    )
    parser.add_argument(
        "--min-input-size",
        type=int,
        default=DEFAULT_MIN_INPUT_SIZE,
        help=f"Pad image width/height to at least this size before inference. Default: {DEFAULT_MIN_INPUT_SIZE}",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="Optional output path. By default saves next to the source image.",
    )
    parser.add_argument(
        "--network-timeout",
        type=float,
        default=1200.0,
        help="Triton client network timeout in seconds. Default: 1200",
    )
    return parser.parse_args()


def crop_to_multiple(img_bgr: np.ndarray, multiple: int, min_input_size: int) -> np.ndarray:
    if multiple <= 0:
        return img_bgr

    height, width = img_bgr.shape[:2]
    new_height = height if height < min_input_size else (height // multiple) * multiple
    new_width = width if width < min_input_size else (width // multiple) * multiple
    if new_height == 0 or new_width == 0:
        raise ValueError(
            f"Image size {width}x{height} is smaller than crop multiple {multiple}."
        )

    if (new_height, new_width) != (height, width):
        logging.info(
            "Cropping image from %sx%s to %sx%s",
            width,
            height,
            new_width,
            new_height,
        )
    return img_bgr[:new_height, :new_width, :]


def pad_to_min_size(img_bgr: np.ndarray, min_input_size: int) -> tuple[np.ndarray, PreprocessInfo]:
    height, width = img_bgr.shape[:2]
    target_height = max(height, min_input_size)
    target_width = max(width, min_input_size)

    info = PreprocessInfo(
        content_height=height,
        content_width=width,
        input_height=target_height,
        input_width=target_width,
    )

    if (target_height, target_width) == (height, width):
        return img_bgr, info

    pad_bottom = target_height - height
    pad_right = target_width - width
    logging.info(
        "Padding image with reflected borders from %sx%s to %sx%s",
        width,
        height,
        target_width,
        target_height,
    )
    padded = cv2.copyMakeBorder(
        img_bgr,
        top=0,
        bottom=pad_bottom,
        left=0,
        right=pad_right,
        borderType=cv2.BORDER_REFLECT_101,
    )
    return padded, info


def read_config_tensor_names(config_path: Path) -> tuple[str, str]:
    model_name = config_path.parent.name
    if model_name in MODEL_TENSOR_NAMES:
        input_name, output_name = MODEL_TENSOR_NAMES[model_name]
        logging.info(
            "Using configured tensor names for %s: input=%s, output=%s",
            model_name,
            input_name,
            output_name,
        )
        return input_name, output_name

    if not config_path.exists():
        raise FileNotFoundError(f"Triton config was not found: {config_path}")

    text = config_path.read_text(encoding="utf-8")
    input_name = _read_first_block_name(text, "input")
    output_name = _read_first_block_name(text, "output")
    logging.info(
        "Read tensor names from %s: input=%s, output=%s",
        config_path,
        input_name,
        output_name,
    )
    return input_name, output_name


def _read_first_block_name(config_text: str, block_name: str) -> str:
    block_match = re.search(rf"{block_name}\s*\[\s*\{{(?P<body>.*?)\}}\s*\]", config_text, re.DOTALL)
    if block_match is None:
        raise ValueError(f"Cannot find '{block_name}' block in Triton config.")

    name_match = re.search(r'name\s*:\s*"(?P<name>[^"]+)"', block_match.group("body"))
    if name_match is None:
        raise ValueError(f"Cannot find tensor name in '{block_name}' block.")

    return name_match.group("name")


def prepare_input(image_path: Path, crop_multiple: int, min_input_size: int) -> tuple[np.ndarray, PreprocessInfo]:
    logging.info("Reading image: %s", image_path)
    img_bgr = cv2.imread(str(image_path), cv2.IMREAD_COLOR)
    if img_bgr is None:
        raise FileNotFoundError(f"Cannot read image: {image_path}")

    logging.info("Source image shape: %s", img_bgr.shape)
    img_bgr = crop_to_multiple(img_bgr, crop_multiple, min_input_size)
    img_bgr, preprocess_info = pad_to_min_size(img_bgr, min_input_size)

    img_rgb = cv2.cvtColor(img_bgr, cv2.COLOR_BGR2RGB)
    arr = img_rgb.astype(np.float32) / 255.0
    arr = np.transpose(arr, (2, 0, 1))[None, ...]
    logging.info("Prepared input tensor shape: %s, dtype=%s", arr.shape, arr.dtype)
    return arr, preprocess_info


def infer(
    *,
    url: str,
    model_name: str,
    model_version: str,
    input_name: str,
    output_name: str,
    arr: np.ndarray,
    network_timeout: float,
) -> np.ndarray:
    logging.info("Connecting to Triton HTTP endpoint: %s", url)
    client = httpclient.InferenceServerClient(
        url=url,
        network_timeout=network_timeout,
    )

    infer_input = httpclient.InferInput(input_name, arr.shape, "FP32")
    infer_input.set_data_from_numpy(arr, binary_data=True)
    infer_output = httpclient.InferRequestedOutput(output_name, binary_data=True)

    request_id = f"test_{model_name}_{arr.shape[2]}x{arr.shape[3]}"
    logging.info(
        "Sending inference request: model=%s, version=%s, request_id=%s",
        model_name,
        model_version,
        request_id,
    )
    start = perf_counter()
    response = client.infer(
        request_id=request_id,
        model_name=model_name,
        model_version=model_version,
        inputs=[infer_input],
        outputs=[infer_output],
    )
    elapsed = perf_counter() - start
    logging.info("Inference finished in %.3f seconds", elapsed)

    result = response.as_numpy(output_name)
    if result is None:
        raise RuntimeError(f"Triton response does not contain output '{output_name}'.")

    logging.info("Received output tensor shape: %s, dtype=%s", result.shape, result.dtype)
    return result


def get_model_scale(model_name: str) -> int:
    scale_match = re.search(r"_x(?P<scale>\d+)$", model_name)
    if scale_match is None:
        raise ValueError(f"Cannot infer scale from model name: {model_name}")
    return int(scale_match.group("scale"))


def sanitize_output_image(sr: np.ndarray) -> np.ndarray:
    finite_mask = np.isfinite(sr)
    invalid_count = sr.size - int(finite_mask.sum())
    if invalid_count:
        logging.warning(
            "Output contains %s non-finite values; replacing NaN/Inf before saving",
            invalid_count,
        )
        sr = np.nan_to_num(sr, nan=0.0, posinf=1.0, neginf=0.0)

    finite_values = sr[np.isfinite(sr)]
    if finite_values.size:
        logging.info(
            "Output value range before clipping: min=%.6f, max=%.6f",
            float(finite_values.min()),
            float(finite_values.max()),
        )

    return np.clip(sr, 0.0, 1.0)


def save_output(
    result: np.ndarray,
    source_path: Path,
    model_name: str,
    preprocess_info: PreprocessInfo,
    output_path: Path | None,
) -> Path:
    if result.ndim != 4 or result.shape[0] != 1 or result.shape[1] != 3:
        raise ValueError(f"Expected output shape [1, 3, H, W], got {result.shape}.")

    sr = result[0].transpose(1, 2, 0)

    scale = get_model_scale(model_name)
    output_content_height = preprocess_info.content_height * scale
    output_content_width = preprocess_info.content_width * scale
    if output_content_height > sr.shape[0] or output_content_width > sr.shape[1]:
        raise ValueError(
            "Output tensor is smaller than expected useful area: "
            f"output={sr.shape[1]}x{sr.shape[0]}, "
            f"useful={output_content_width}x{output_content_height}."
        )

    if (output_content_height, output_content_width) != sr.shape[:2]:
        logging.info(
            "Removing padded area from output: %sx%s -> %sx%s",
            sr.shape[1],
            sr.shape[0],
            output_content_width,
            output_content_height,
        )
        sr = sr[:output_content_height, :output_content_width, :]

    sr = sanitize_output_image(sr)
    sr_uint8 = (sr * 255.0).round().astype(np.uint8)
    sr_bgr = cv2.cvtColor(sr_uint8, cv2.COLOR_RGB2BGR)

    if output_path is None:
        output_path = source_path.with_name(f"{source_path.stem}_{model_name}{source_path.suffix}")
    else:
        output_path = output_path.resolve()
        output_path.parent.mkdir(parents=True, exist_ok=True)

    success = cv2.imwrite(str(output_path), sr_bgr)
    if not success:
        raise RuntimeError(f"Failed to save output image: {output_path}")

    logging.info("Saved output image: %s", output_path)
    return output_path


def main() -> None:
    configure_logging()
    args = parse_args()

    image_path = args.image.resolve()
    config_path = args.model_repository.resolve() / args.model / "config.pbtxt"

    logging.info("Selected model: %s", args.model)
    input_name, output_name = read_config_tensor_names(config_path)
    arr, preprocess_info = prepare_input(image_path, args.crop_multiple, args.min_input_size)
    result = infer(
        url=args.url,
        model_name=args.model,
        model_version=args.model_version,
        input_name=input_name,
        output_name=output_name,
        arr=arr,
        network_timeout=args.network_timeout,
    )
    output_path = save_output(result, image_path, args.model, preprocess_info, args.output)
    print(f"Saved: {output_path}")


if __name__ == "__main__":
    main()

# python test_infer\test_triton_inference.py test_infer\images\test_tensorrt_128x128.png image_scale_l_x2 --url localhost:8100 --model-version 1
