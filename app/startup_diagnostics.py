"""Safe startup-failure location formatting."""


def exception_location(exc):
    """Return the deepest application traceback frame without exception text."""
    import traceback
    from pathlib import Path

    frames = traceback.extract_tb(exc.__traceback__) if exc.__traceback__ else []
    if not frames:
        return "unknown"
    # Prefer application code over a final frame in httpx/SQLAlchemy internals.
    app_frames = [frame for frame in frames if "app" in Path(frame.filename).parts]
    frame = app_frames[-1] if app_frames else frames[-1]
    return f"{Path(frame.filename).name}:{frame.name}:{frame.lineno}"
