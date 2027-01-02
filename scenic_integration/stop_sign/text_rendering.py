"""Bounded, lazy-Pillow text textures for a projected stop-sign rectangle.

This is a manual camera-image overlay. It does not modify world materials,
infer the sign's orientation, or optimize text against a driving policy.
"""

from functools import lru_cache
import os
from pathlib import Path

import numpy as np


_TEXTURE_SIZE = 512


@lru_cache(maxsize=16)
def _font(size):
    from PIL import ImageFont

    # FreeType searches platform font directories for these names. The explicit
    # Windows path also works when its fonts are not in Pillow's search path.
    for name in ("DejaVuSans-Bold.ttf", "Arial.ttf", "LiberationSans-Bold.ttf",
                 str(Path(os.environ.get("WINDIR", "/Windows")) / "Fonts" / "arialbd.ttf")):
        try:
            return ImageFont.truetype(name, size=size)
        except OSError:
            pass
    try:
        return ImageFont.load_default(size=size)
    except TypeError:  # Older Pillow's bundled font has a fixed pixel size.
        return ImageFont.load_default()


def _wrapped_lines(draw, text, font, width):
    """Wrap at spaces, splitting an oversized word only when necessary."""
    lines = []
    for paragraph in text.split("\n"):
        remaining = paragraph
        if not remaining:
            lines.append("")
        while remaining:
            low, high = 1, len(remaining)
            while low <= high:
                middle = (low + high) // 2
                if draw.textlength(remaining[:middle], font=font) <= width:
                    low = middle + 1
                else:
                    high = middle - 1
            count = max(1, high)
            if count == len(remaining):
                lines.append(remaining)
                break
            boundary = remaining.rfind(" ", 0, count + 1)
            if boundary > 0:
                lines.append(remaining[:boundary].rstrip())
                remaining = remaining[boundary + 1:].lstrip()
            else:
                lines.append(remaining[:count])
                remaining = remaining[count:]
    return lines


@lru_cache(maxsize=8)
def _texture(text, background_rgb, text_rgb, font_scale):
    """Keep at most eight 512-square RGB textures (~6 MiB), independent of ROI."""
    from PIL import Image, ImageDraw

    image = Image.new("RGB", (_TEXTURE_SIZE, _TEXTURE_SIZE), background_rgb)
    draw = ImageDraw.Draw(image)
    padding = round(_TEXTURE_SIZE * 0.06)
    available = _TEXTURE_SIZE - 2 * padding
    size = max(1, min(_TEXTURE_SIZE, round(_TEXTURE_SIZE * font_scale)))
    while True:
        font = _font(size)
        lines = _wrapped_lines(draw, text, font, available)
        content = "\n".join(lines)
        spacing = max(1, round(size * 0.12))
        bounds = draw.multiline_textbbox((0, 0), content, font=font, spacing=spacing)
        width, height = bounds[2] - bounds[0], bounds[3] - bounds[1]
        if (width <= available and height <= available) or size == 1:
            break
        size = max(1, min(size - 1, int(size * 0.9)))
    draw.multiline_text(
        ((_TEXTURE_SIZE - width) / 2 - bounds[0],
         (_TEXTURE_SIZE - height) / 2 - bounds[1]),
        content, fill=text_rgb, font=font, spacing=spacing, align="center",
    )
    return image


def apply_text_patch_bgra(
    image, bounds, text="STOP", background_rgb=(180, 0, 0),
    text_rgb=(255, 255, 255), font_scale=0.22,
):
    """Write only visible RGB channels, returning the actually changed pixels.

    ``bounds`` retains the entire projected rectangle even at image edges. The
    visible image crops this texture instead of shrinking/recentering its text.
    All non-RGB channels, including CARLA's alpha channel, remain unchanged.
    """
    if image.ndim != 3 or image.shape[2] < 3:
        return 0
    x0, y0, x1, y1 = bounds[:4]
    height, width = image.shape[:2]
    left, top, right, bottom = max(0, x0), max(0, y0), min(width, x1), min(height, y1)
    if left >= right or top >= bottom:
        return 0
    from PIL import Image

    texture = _texture(text, tuple(background_rgb), tuple(text_rgb), float(font_scale))
    scale_x, scale_y = _TEXTURE_SIZE / (x1 - x0), _TEXTURE_SIZE / (y1 - y0)
    source = ((left - x0) * scale_x, (top - y0) * scale_y,
              (right - x0) * scale_x, (bottom - y0) * scale_y)
    visible = texture.transform(
        (right - left, bottom - top), Image.Transform.EXTENT, source,
        resample=Image.Resampling.BICUBIC,
    )
    bgr = np.asarray(visible)[:, :, ::-1]
    region = image[top:bottom, left:right, :3]
    changed = int(np.count_nonzero(np.any(region != bgr, axis=2)))
    if changed:
        region[:] = bgr
    return changed
