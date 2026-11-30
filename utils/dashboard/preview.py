"""Fast, presentation-only camera encoding; recordings keep their PNG source."""
from __future__ import annotations

import io


def encode_preview(rgb) -> bytes:
    """Encode an RGB image at its original size without changing source pixels.

    JPEG is only for the live preview. Do not feed this encoding to a policy,
    metric, or recorder that expects the original camera pixels. Errors remain
    visible rather than silently substituting a placeholder or stale frame.
    """
    import numpy as np
    from PIL import Image

    pixels = np.asarray(rgb, dtype=np.uint8)
    if pixels.ndim != 3 or pixels.shape[2] != 3:
        raise ValueError("Camera preview requires an RGB image")
    buffer = io.BytesIO()
    Image.fromarray(pixels).save(buffer, format="JPEG", quality=80, optimize=False)
    return buffer.getvalue()


PREVIEW_SCRIPT = r"""
    // Keep the displayed image until a replacement is decoded. At most one
    // decode and one newest requested source are retained per camera.
    const previewImages = new WeakMap();
    function updatePreviewImage(image, source) {
      if (!image || !source) return;
      let state = previewImages.get(image);
      if (!state) {
        state = {shown: image.getAttribute('src') || '', wanted: '', loading: null};
        previewImages.set(image, state);
      }
      if (state.wanted === source && (state.loading || state.shown === source)) return;
      state.wanted = source;
      function loadNewest() {
        if (state.loading || state.wanted === state.shown) return;
        const requested = state.wanted, decoded = new Image();
        state.loading = decoded;
        function finish(ok) {
          if (state.loading !== decoded) return;
          state.loading = null;
          // A single decode is in flight, so completions stay ordered. Show
          // the latest completed frame even if newer input arrived meanwhile;
          // discarding it could freeze the view under sustained decode load.
          if (ok && image.isConnected !== false) {
            image.src = requested;
            state.shown = requested;
          }
          if (state.wanted !== requested) loadNewest();
        }
        decoded.onload = () => {
          if (typeof decoded.decode === 'function') {
            decoded.decode().then(() => finish(true), () => finish(false));
          } else finish(true);
        };
        decoded.onerror = () => finish(false);
        decoded.src = requested;
      }
      loadNewest();
    }
"""

PREVIEW_REFRESH_SCRIPT = r"""
    let previewRefreshTimer = null, previewRefreshInFlight = false;
    async function refresh() {
      if (document.hidden || previewRefreshInFlight) return;
      previewRefreshInFlight = true;
      const started = performance.now();
      try {
        await refreshOnce();
      } catch (error) {
        console.debug('TRACR preview refresh failed', error);
      } finally {
        previewRefreshInFlight = false;
        if (!document.hidden) {
          clearTimeout(previewRefreshTimer);
          previewRefreshTimer = setTimeout(refresh, Math.max(0, 100 - (performance.now() - started)));
        }
      }
    }
    document.addEventListener('visibilitychange', () => {
      clearTimeout(previewRefreshTimer);
      previewRefreshTimer = null;
      if (!document.hidden) refresh();
    });
    refresh();
"""
