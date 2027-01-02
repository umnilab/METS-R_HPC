"""Browser dashboard: experiments, live runs, training, replay and comparison."""

from .server import Dashboard

__all__ = ["Dashboard", "replay", "compare"]


def replay(run, *, host="127.0.0.1", port=0, open_browser=False):
    """Open a recorded run or bundle. Needs no simulator. Close the returned dashboard when done."""
    dashboard = Dashboard(host, port)
    try:
        monitor = dashboard.replay(run)
    except BaseException:
        dashboard.close()
        raise
    dashboard.page = f"{dashboard.url}#run?key={monitor.key}"
    if open_browser:
        import webbrowser
        webbrowser.open(dashboard.page)
    return dashboard


def compare(runs, *, host="127.0.0.1", port=0, open_browser=False):
    """Compare recorded runs side by side. Close the returned dashboard when done."""
    dashboard = Dashboard(host, port)
    try:
        dashboard.page = dashboard.compare(runs)
    except BaseException:
        dashboard.close()
        raise
    if open_browser:
        import webbrowser
        webbrowser.open(dashboard.page)
    return dashboard
