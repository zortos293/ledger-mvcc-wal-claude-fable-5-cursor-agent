"""Single-writer data-directory lock.

The lock is an OS-level advisory file lock, so it is released automatically by
the operating system when the holding process dies for any reason (including
SIGKILL / TerminateProcess). A stale lock file left behind by a dead process
is therefore never an obstacle: the lock itself vanished with the process.
"""

import os

LOCK_FILENAME = "lock"

if os.name == "nt":
    import msvcrt

    def acquire_lock(path):
        """Try to lock `path`. Returns an open fd on success, None if held."""
        fd = os.open(path, os.O_CREAT | os.O_RDWR)
        try:
            # msvcrt.locking locks a byte range starting at the current file
            # position; make sure at least one byte exists to lock.
            if os.fstat(fd).st_size == 0:
                os.write(fd, b"\0")
            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
        except OSError:
            os.close(fd)
            return None
        return fd

else:
    import fcntl

    def acquire_lock(path):
        """Try to lock `path`. Returns an open fd on success, None if held."""
        fd = os.open(path, os.O_CREAT | os.O_RDWR)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            os.close(fd)
            return None
        return fd
