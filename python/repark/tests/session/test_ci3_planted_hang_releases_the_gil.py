import ctypes


def test_a_planted_native_hang_that_releases_the_interpreter_lock() -> None:
    lock = ctypes.create_string_buffer(64)
    library = ctypes.CDLL(None)
    library.pthread_mutex_lock(lock)
    library.pthread_mutex_lock(lock)
