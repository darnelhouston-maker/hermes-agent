"""Read-only process-session metadata for diagnostic bundles on older runtimes."""
import os
import sys


def process_session_id(pid: int | None = None) -> int | None:
    if pid is not None and (type(pid) is not int or not 0 < pid <= 0xFFFFFFFF):
        return None
    if sys.platform != "win32":
        return None
    import ctypes
    from ctypes import wintypes
    try:
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        query = kernel32.ProcessIdToSessionId
        query.argtypes = (wintypes.DWORD, ctypes.POINTER(wintypes.DWORD))
        query.restype = wintypes.BOOL
        session_id = wintypes.DWORD()
        if query(os.getpid() if pid is None else pid, ctypes.byref(session_id)):
            return session_id.value
    except (AttributeError, OSError, TypeError, ValueError, OverflowError):
        return None
    return None
