from app.startup_diagnostics import exception_location


def test_exception_location_reports_source_frame_without_exception_message():
    def failing_operation():
        raise ValueError("sensitive response body must not be exposed")

    try:
        failing_operation()
    except ValueError as exc:
        location = exception_location(exc)

    assert location.startswith("test_startup_diagnostics.py:failing_operation:")
    assert "sensitive" not in location
