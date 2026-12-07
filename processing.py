"""Image-processing logic (no UI code). Reused later by the Dask and Ray screens."""
import time
from pathlib import Path

import numpy as np
from PIL import Image
from scipy.signal import convolve2d

KERNEL_SIZE = 9
SIGMA = 2.0


def gaussian_kernel(size=KERNEL_SIZE, sigma=SIGMA):
    """Normalized 2-D Gaussian kernel (entries sum to 1)."""
    ax = np.arange(size) - (size - 1) / 2
    g = np.exp(-(ax ** 2) / (2 * sigma ** 2))
    k = np.outer(g, g)
    return k / k.sum()


def load_image(source):
    """Load a path or file-like object as an RGB uint8 array (H, W, 3)."""
    return np.asarray(Image.open(source).convert("RGB"))


def load_folder(folder):
    """Load every PNG in a folder, sorted by name -> list of (name, array)."""
    return [(p.name, load_image(p)) for p in sorted(Path(folder).glob("*.png"))]


def blur_image(img, kernel):
    """Gaussian blur: the same scipy convolve2d on each RGB channel; output keeps (H, W, 3)."""
    channels = [
        convolve2d(img[:, :, c].astype(np.float64), kernel, mode="same", boundary="symm")
        for c in range(3)
    ]
    return np.clip(np.rint(np.stack(channels, axis=2)), 0, 255).astype(np.uint8)


def process_task(name, img, kernel):
    """One unit of work. Only the filtering sits between the two perf_counter() calls."""
    start = time.perf_counter()
    out = blur_image(img, kernel)
    end = time.perf_counter()
    return {"name": name, "output": out, "abs_start": start, "abs_end": end}


def run_sequential(images, kernel):
    """Plain Python loop: one image at a time. Returns (records, total_seconds).

    No UI calls and no sleeps happen inside this function.
    """
    records = []
    t0 = time.perf_counter()
    for order, (name, img) in enumerate(images, start=1):
        r = process_task(name, img, kernel)
        r["order"] = order
        r["start"] = r["abs_start"] - t0      # seconds since the loop began
        r["end"] = r["abs_end"] - t0
        r["duration"] = r["end"] - r["start"]
        records.append(r)
    total = time.perf_counter() - t0
    return records, total
