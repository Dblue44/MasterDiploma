import numpy as np
from pydantic import BaseModel, ConfigDict


class TritonTileValidRegion(BaseModel):
    crop_left: int
    crop_top: int
    crop_right: int
    crop_bottom: int
    valid_x: int
    valid_y: int
    valid_w: int
    valid_h: int


class TritonTileMetadata(TritonTileValidRegion):
    x: int
    y: int
    size: int
    artifact_margin: int


class TritonSourceTile(TritonTileMetadata):
    model_config = ConfigDict(arbitrary_types_allowed=True)

    image: np.ndarray


class TritonTileInput(TritonTileMetadata):
    model_config = ConfigDict(arbitrary_types_allowed=True)

    batch: np.ndarray


class UpscaledTritonTile(TritonTileMetadata):
    model_config = ConfigDict(arbitrary_types_allowed=True)

    image: np.ndarray


class PreparedTritonTiles(BaseModel):
    original_shape: tuple[int, int]
    prepared_shape: tuple[int, int]
    need_splitting: bool
    artifact_margin: int
    inputs: list[TritonTileInput]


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


def _split_axis_starts(length: int, tile_size: int, artifact_margin: int = 0) -> list[int]:
    """Возвращает старты тайлов с overlap для отбрасывания ненадежных краев."""
    if length <= tile_size:
        return [0]
    if artifact_margin < 0:
        raise ValueError("[ImageWorker] artifact_margin must be non-negative")
    if tile_size <= 2 * artifact_margin:
        raise ValueError("[ImageWorker] tile_size must be greater than 2 * artifact_margin")

    step = tile_size - 2 * artifact_margin if artifact_margin > 0 else tile_size
    last_start = length - tile_size

    starts = [0]
    while starts[-1] != last_start:
        next_start = starts[-1] + step
        if next_start >= last_start:
            starts.append(last_start)
        else:
            starts.append(next_start)

    return starts


def _triton_tile_valid_region(
        x: int,
        y: int,
        size: int,
        image_w: int,
        image_h: int,
        artifact_margin: int,
) -> TritonTileValidRegion:
    """Возвращает crop и валидную область тайла в координатах подготовленного изображения."""
    crop_left = 0 if x == 0 else artifact_margin
    crop_top = 0 if y == 0 else artifact_margin
    crop_right = 0 if x + size >= image_w else artifact_margin
    crop_bottom = 0 if y + size >= image_h else artifact_margin

    valid_w = size - crop_left - crop_right
    valid_h = size - crop_top - crop_bottom
    if valid_w <= 0 or valid_h <= 0:
        raise ValueError("[ImageWorker] artifact_margin leaves an empty valid tile region")

    return TritonTileValidRegion(
        crop_left=crop_left,
        crop_top=crop_top,
        crop_right=crop_right,
        crop_bottom=crop_bottom,
        valid_x=x + crop_left,
        valid_y=y + crop_top,
        valid_w=valid_w,
        valid_h=valid_h,
    )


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
        artifact_margin: int = 4,
) -> list[TritonSourceTile]:
    """
    Делит подготовленное изображение на одинаковые квадратные Triton-тайлы с overlap.

    artifact_margin задается в пикселях исходного подготовленного изображения. Каждый
    внутренний край тайла помечается как ненадежный и не используется при склейке.
    Старты соседних тайлов идут с шагом tile_size - 2*artifact_margin, чтобы cropped
    valid-области покрывали изображение без дыр.
    """
    if img_bgr is None:
        raise ValueError("[ImageWorker] Cannot split empty image")
    if img_bgr.ndim != 3 or img_bgr.shape[2] != 3:
        raise ValueError("[ImageWorker] Expected BGR image with shape H x W x 3")
    if artifact_margin < 0:
        raise ValueError("[ImageWorker] artifact_margin must be non-negative")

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
    if tile_size <= 2 * artifact_margin:
        raise ValueError("[ImageWorker] tile_size must be greater than 2 * artifact_margin")

    x_starts = _split_axis_starts(w, tile_size, artifact_margin=artifact_margin)
    y_starts = _split_axis_starts(h, tile_size, artifact_margin=artifact_margin)

    tiles: list[TritonSourceTile] = []
    for y in y_starts:
        for x in x_starts:
            valid_region = _triton_tile_valid_region(
                x=x,
                y=y,
                size=tile_size,
                image_w=w,
                image_h=h,
                artifact_margin=artifact_margin,
            )
            tiles.append(
                TritonSourceTile(
                    image=img_bgr[y:y + tile_size, x:x + tile_size],
                    x=x,
                    y=y,
                    size=tile_size,
                    artifact_margin=artifact_margin,
                    **valid_region.model_dump(),
                )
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
        artifact_margin: int = 4,
) -> PreparedTritonTiles:
    """
    Готовит BGR-изображение к Triton: паддит, режет на overlap-тайлы при необходимости,
    и возвращает batch-массивы формы (1, 3, H, W) вместе с crop metadata.

    Результат содержит:
    - original_shape: исходные (H, W);
    - prepared_shape: (H, W) после паддинга перед Triton;
    - need_splitting: были ли сформированы тайлы;
    - artifact_margin: размер ненадежного края тайла в пикселях до scale;
    - inputs: список TritonTileInput с batch, x, y, size, crop_* и valid_*.
    """
    if img_bgr is None:
        raise ValueError("[ImageWorker] Cannot prepare empty image")
    if img_bgr.ndim != 3 or img_bgr.shape[2] != 3:
        raise ValueError("[ImageWorker] Expected BGR image with shape H x W x 3")
    if artifact_margin < 0:
        raise ValueError("[ImageWorker] artifact_margin must be non-negative")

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
            artifact_margin=artifact_margin,
        )
    else:
        source_tiles = [
            TritonSourceTile(
                image=padded_img,
                x=0,
                y=0,
                size=prepared_h,
                artifact_margin=artifact_margin,
                **_triton_tile_valid_region(
                    x=0,
                    y=0,
                    size=prepared_h,
                    image_w=prepared_w,
                    image_h=prepared_h,
                    artifact_margin=0,
                ).model_dump(),
            )
        ]

    inputs: list[TritonTileInput] = []
    for tile in source_tiles:
        inputs.append(
            TritonTileInput(
                batch=bgr_image_to_triton_input(tile.image),
                x=tile.x,
                y=tile.y,
                size=tile.size,
                artifact_margin=tile.artifact_margin,
                crop_left=tile.crop_left,
                crop_top=tile.crop_top,
                crop_right=tile.crop_right,
                crop_bottom=tile.crop_bottom,
                valid_x=tile.valid_x,
                valid_y=tile.valid_y,
                valid_w=tile.valid_w,
                valid_h=tile.valid_h,
            )
        )

    return PreparedTritonTiles(
        original_shape=(h_old, w_old),
        prepared_shape=(prepared_h, prepared_w),
        need_splitting=need_splitting,
        artifact_margin=artifact_margin,
        inputs=inputs,
    )


def stitch_upscaled_triton_tiles(
        upscaled_tiles: list[UpscaledTritonTile],
        output_shape: tuple[int, int] | None = None,
        scale: int = 2,
) -> np.ndarray:
    """
    Склеивает увеличенные тайлы обратно в одно изображение с учетом crop metadata.

    upscaled_tiles должны содержать:
    - image: увеличенный тайл H*scale x W*scale x C;
    - x, y: координаты входного тайла до увеличения;
    - size: размер входного квадратного тайла до увеличения.

    При склейке используется только валидная область тайла, заданная crop metadata.
    """
    if not upscaled_tiles:
        raise ValueError("[ImageWorker] Cannot stitch empty tile list")
    if scale <= 0:
        raise ValueError("[ImageWorker] scale must be positive")

    if output_shape is None:
        output_h = max(
            tile.valid_y + tile.valid_h
            for tile in upscaled_tiles
        )
        output_w = max(
            tile.valid_x + tile.valid_w
            for tile in upscaled_tiles
        )
    else:
        output_h, output_w = output_shape[:2]

    first_tile = upscaled_tiles[0].image
    if first_tile is None or first_tile.ndim != 3:
        raise ValueError("[ImageWorker] Expected upscaled tile image with shape H x W x C")

    channels = first_tile.shape[2]
    out_h = int(output_h) * scale
    out_w = int(output_w) * scale
    accumulator = np.zeros((out_h, out_w, channels), dtype=np.float32)
    weights = np.zeros((out_h, out_w, 1), dtype=np.float32)

    for tile in upscaled_tiles:
        tile_img = tile.image
        x = tile.x
        y = tile.y
        tile_size = tile.size
        scaled_tile_size = tile_size * scale

        if tile_img is None or tile_img.ndim != 3 or tile_img.shape[2] != channels:
            raise ValueError("[ImageWorker] All upscaled tiles must have shape H x W x C with same channels")
        if tile_img.shape[0] != scaled_tile_size or tile_img.shape[1] != scaled_tile_size:
            raise ValueError(
                f"[ImageWorker] Upscaled tile has unexpected shape: "
                f"{tile_img.shape[:2]}, expected {scaled_tile_size}x{scaled_tile_size}"
            )

        crop_left = tile.crop_left
        crop_top = tile.crop_top
        crop_right = tile.crop_right
        crop_bottom = tile.crop_bottom

        if min(crop_left, crop_top, crop_right, crop_bottom) < 0:
            raise ValueError("[ImageWorker] Tile crop values must be non-negative")
        if crop_left + crop_right >= tile_size or crop_top + crop_bottom >= tile_size:
            raise ValueError("[ImageWorker] Tile crop values leave an empty valid region")

        src_x0 = crop_left * scale
        src_y0 = crop_top * scale
        src_x1 = (tile_size - crop_right) * scale
        src_y1 = (tile_size - crop_bottom) * scale

        dst_x0 = (x + crop_left) * scale
        dst_y0 = (y + crop_top) * scale
        dst_x1 = dst_x0 + (src_x1 - src_x0)
        dst_y1 = dst_y0 + (src_y1 - src_y0)

        if dst_x0 < 0 or dst_y0 < 0 or dst_x1 > out_w or dst_y1 > out_h:
            raise ValueError("[ImageWorker] Cropped tile region is outside output image bounds")

        accumulator[dst_y0:dst_y1, dst_x0:dst_x1] += tile_img[src_y0:src_y1, src_x0:src_x1].astype(np.float32)
        weights[dst_y0:dst_y1, dst_x0:dst_x1] += 1.0

    if np.any(weights == 0):
        raise ValueError("[ImageWorker] Tile grid does not cover the full output image")

    stitched = accumulator / weights
    if np.issubdtype(first_tile.dtype, np.integer):
        dtype_info = np.iinfo(first_tile.dtype)
        stitched = np.clip(np.round(stitched), dtype_info.min, dtype_info.max).astype(first_tile.dtype)
    else:
        stitched = stitched.astype(first_tile.dtype, copy=False)

    return stitched
