import numpy as np

def _mirror_axis_indices(length: int, target_length: int) -> np.ndarray:
    """Возвращает индексы для зеркального достраивания оси до target_length."""
    if length <= 0:
        raise ValueError("[ImageWorker] Cannot pad image with empty dimension")
    if target_length < length:
        raise ValueError("[ImageWorker] target_length must be greater than or equal to length")
    if length == 1:
        return np.zeros(target_length, dtype=np.int64)

    idx = np.arange(target_length, dtype=np.int64) % (2 * length)
    return np.where(idx < length, idx, 2 * length - idx - 1)


def _split_axis_starts(length: int, tile_size: int) -> list[int]:
    """Возвращает старты тайлов так, чтобы последний тайл прижимался к правому/нижнему краю."""
    if length <= tile_size:
        return [0]

    starts = list(range(0, length - tile_size + 1, tile_size))
    last_start = length - tile_size
    if starts[-1] != last_start:
        starts.append(last_start)
    return starts


def pad_image_to_triton_square(
        img_bgr: np.ndarray,
        min_size: int = 256,
        max_size: int = 512,
        size_multiple: int = 8,
) -> tuple[np.ndarray, bool]:
    """
    Достраивает BGR-изображение зеркальным паддингом под TensorRT-профиль.

    Если обе стороны помещаются в max_size, результатом будет квадрат S x S.
    Если одна из сторон больше max_size, эта сторона сохраняется, стороны меньше min_size
    достраиваются до min_size, а вторым значением возвращается needSplitting=True.
    """
    if img_bgr is None:
        raise ValueError("[ImageWorker] Cannot pad empty image")
    if img_bgr.ndim != 3 or img_bgr.shape[2] != 3:
        raise ValueError("[ImageWorker] Expected BGR image with shape H x W x 3")

    h_old, w_old = img_bgr.shape[:2]
    if h_old <= 0 or w_old <= 0:
        raise ValueError("[ImageWorker] Cannot pad image with empty dimension")
    if size_multiple <= 0:
        raise ValueError("[ImageWorker] size_multiple must be positive")

    target_side = ((max(h_old, w_old, min_size) + size_multiple - 1) // size_multiple) * size_multiple
    need_splitting = target_side > max_size

    if need_splitting:
        target_h = (
            h_old if h_old > max_size
            else ((max(h_old, min_size) + size_multiple - 1) // size_multiple) * size_multiple
        )
        target_w = (
            w_old if w_old > max_size
            else ((max(w_old, min_size) + size_multiple - 1) // size_multiple) * size_multiple
        )
    else:
        target_h = target_side
        target_w = target_side

    if h_old == target_h and w_old == target_w:
        return img_bgr, need_splitting

    row_idx = _mirror_axis_indices(h_old, target_h)
    col_idx = _mirror_axis_indices(w_old, target_w)
    return img_bgr[row_idx[:, None], col_idx], need_splitting


def split_image_to_equal_triton_squares(
        img_bgr: np.ndarray,
        min_size: int = 256,
        max_size: int = 512,
) -> list[dict[str, object]]:
    """
    Делит изображение на одинаковые квадратные области для Triton.

    Размер области берется как min(height, width), если он в диапазоне [min_size, max_size].
    Если обе стороны больше max_size, используется max_size. Крайние правые и нижние
    области прижимаются к соответствующим краям изображения.
    """
    if img_bgr is None:
        raise ValueError("[ImageWorker] Cannot split empty image")
    if img_bgr.ndim != 3 or img_bgr.shape[2] != 3:
        raise ValueError("[ImageWorker] Expected BGR image with shape H x W x 3")

    h, w = img_bgr.shape[:2]
    if h <= 0 or w <= 0:
        raise ValueError("[ImageWorker] Cannot split image with empty dimension")

    tile_size = min(h, w)

    if tile_size < min_size:
        raise ValueError(
            f"[ImageWorker] Image must be padded before splitting: {h}x{w}, min_size={min_size}"
        )
    if tile_size > max_size:
        tile_size = max_size

    tile_size = (tile_size // 8) * 8

    if tile_size < min_size:
        tile_size = min_size

    x_starts = _split_axis_starts(w, tile_size)
    y_starts = _split_axis_starts(h, tile_size)

    tiles = []
    for y in y_starts:
        for x in x_starts:
            tiles.append(
                {
                    "image": img_bgr[y:y + tile_size, x:x + tile_size],
                    "x": x,
                    "y": y,
                    "size": tile_size,
                }
            )
    return tiles


def bgr_image_to_triton_input(img_bgr: np.ndarray) -> np.ndarray:
    """BGR uint8 HWC -> RGB float32 NCHW [0, 1] with batch dimension."""
    if img_bgr is None:
        raise ValueError("[ImageWorker] Cannot convert empty image")
    if img_bgr.ndim != 3 or img_bgr.shape[2] != 3:
        raise ValueError("[ImageWorker] Expected BGR image with shape H x W x 3")

    img = img_bgr.astype(np.float32) / 255.0
    img = np.transpose(img[:, :, [2, 1, 0]], (2, 0, 1))
    return np.expand_dims(img, axis=0).astype(np.float32, copy=False)


def triton_output_to_bgr_image(scaled: np.ndarray) -> np.ndarray:
    """RGB float32 NCHW [0, 1] from Triton -> BGR HWC float32 [0, 1]."""
    if scaled is None:
        raise ValueError("[ImageWorker] Triton returned None")
    if scaled.ndim != 4 or scaled.shape[0] != 1:
        raise ValueError("[ImageWorker] Unexpected output shape from Triton")

    scaled = scaled[0]
    scaled = np.transpose(scaled, (1, 2, 0))
    return scaled[:, :, [2, 1, 0]].astype(np.float32, copy=False)


def prepare_image_for_triton_tiles(
        img_bgr: np.ndarray,
        min_size: int = 256,
        max_size: int = 512,
        size_multiple: int = 8,
) -> dict[str, object]:
    """
    Готовит BGR-изображение к Triton: паддит, при необходимости режет на тайлы,
    и возвращает отдельные batch-массивы формы (1, 3, H, W).

    Результат содержит:
    - original_shape: исходные (H, W);
    - prepared_shape: (H, W) после паддинга перед Triton;
    - need_splitting: были ли сформированы тайлы;
    - inputs: список словарей с batch, x, y, size.
    """
    if img_bgr is None:
        raise ValueError("[ImageWorker] Cannot prepare empty image")
    if img_bgr.ndim != 3 or img_bgr.shape[2] != 3:
        raise ValueError("[ImageWorker] Expected BGR image with shape H x W x 3")

    h_old, w_old = img_bgr.shape[:2]
    padded_img, need_splitting = pad_image_to_triton_square(
        img_bgr,
        min_size=min_size,
        max_size=max_size,
        size_multiple=size_multiple,
    )
    prepared_h, prepared_w = padded_img.shape[:2]

    if need_splitting:
        source_tiles = split_image_to_equal_triton_squares(
            padded_img,
            min_size=min_size,
            max_size=max_size,
        )
    else:
        source_tiles = [
            {
                "image": padded_img,
                "x": 0,
                "y": 0,
                "size": prepared_h,
            }
        ]

    inputs = []
    for tile in source_tiles:
        inputs.append(
            {
                "batch": bgr_image_to_triton_input(tile["image"]),
                "x": int(tile["x"]),
                "y": int(tile["y"]),
                "size": int(tile["size"]),
            }
        )

    return {
        "original_shape": (h_old, w_old),
        "prepared_shape": (prepared_h, prepared_w),
        "need_splitting": need_splitting,
        "inputs": inputs,
    }


def stitch_upscaled_triton_tiles(
        upscaled_tiles: list[dict[str, object]],
        output_shape: tuple[int, int] | None = None,
        scale: int = 2,
) -> np.ndarray:
    """
    Склеивает увеличенные тайлы обратно в одно изображение.

    upscaled_tiles должны содержать словари с ключами:
    - image: увеличенный тайл H*scale x W*scale x C;
    - x, y: координаты исходного тайла до увеличения;
    - size: размер исходного квадратного тайла до увеличения.

    Пересекающиеся пиксели усредняются через накопление суммы и карты весов.
    output_shape задается в координатах исходного подготовленного изображения, до увеличения.
    """
    if not upscaled_tiles:
        raise ValueError("[ImageWorker] Cannot stitch empty tile list")
    if scale <= 0:
        raise ValueError("[ImageWorker] scale must be positive")

    if output_shape is None:
        output_h = max(int(tile["y"]) + int(tile["size"]) for tile in upscaled_tiles)
        output_w = max(int(tile["x"]) + int(tile["size"]) for tile in upscaled_tiles)
    else:
        output_h, output_w = output_shape[:2]

    first_tile = upscaled_tiles[0]["image"]
    if first_tile is None or first_tile.ndim != 3:
        raise ValueError("[ImageWorker] Expected upscaled tile image with shape H x W x C")

    channels = first_tile.shape[2]
    out_h = int(output_h) * scale
    out_w = int(output_w) * scale
    accumulator = np.zeros((out_h, out_w, channels), dtype=np.float32)
    weights = np.zeros((out_h, out_w, 1), dtype=np.float32)

    for tile in upscaled_tiles:
        tile_img = tile["image"]
        x = int(tile["x"]) * scale
        y = int(tile["y"]) * scale
        tile_size = int(tile["size"]) * scale

        if tile_img is None or tile_img.ndim != 3 or tile_img.shape[2] != channels:
            raise ValueError("[ImageWorker] All upscaled tiles must have shape H x W x C with same channels")
        if tile_img.shape[0] != tile_size or tile_img.shape[1] != tile_size:
            raise ValueError(
                f"[ImageWorker] Upscaled tile has unexpected shape: "
                f"{tile_img.shape[:2]}, expected {tile_size}x{tile_size}"
            )

        x_end = x + tile_size
        y_end = y + tile_size
        if x < 0 or y < 0 or x_end > out_w or y_end > out_h:
            raise ValueError("[ImageWorker] Upscaled tile is outside output image bounds")

        accumulator[y:y_end, x:x_end] += tile_img.astype(np.float32)
        weights[y:y_end, x:x_end] += 1.0

    if np.any(weights == 0):
        raise ValueError("[ImageWorker] Tile grid does not cover the full output image")

    stitched = accumulator / weights
    if np.issubdtype(first_tile.dtype, np.integer):
        dtype_info = np.iinfo(first_tile.dtype)
        stitched = np.clip(np.round(stitched), dtype_info.min, dtype_info.max).astype(first_tile.dtype)
    else:
        stitched = stitched.astype(first_tile.dtype, copy=False)

    return stitched
