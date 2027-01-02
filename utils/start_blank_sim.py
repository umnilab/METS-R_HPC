"""Checkout entry point for the installed blank simulator launcher."""
if __name__ == "__main__":
    import importlib.util
    from pathlib import Path
    import sys

    if importlib.util.find_spec("metsr") is None:
        sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
    from metsr.utils.start_blank_sim import WorkingDirectoryUnavailable, main

    try:
        raise SystemExit(main())
    except WorkingDirectoryUnavailable as exc:
        raise SystemExit(str(exc)) from None
else:
    import _metsr_checkout

    _metsr_checkout.alias(__name__, "metsr.utils.start_blank_sim")
