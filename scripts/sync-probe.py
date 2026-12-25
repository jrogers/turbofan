"""How long a small append and its sync take, in a file of <dir> that grows with each, in one whose space
was only reserved (fallocate), and in one whose space was written ahead with zeros: p50, p99 in µs.
`sync-probe.py <dir>`; scripts/aws-bench.sh runs it on the nodes with PROBE=1. Linux only."""
import os
import sys
import time

RECORD = b"x" * 128
WRITES = 10_000
path = os.path.join(sys.argv[1], "sync-probe")

for round_ in range(2):
    for space in ("grows", "reserved", "zeroed"):
        fd = os.open(path, os.O_CREAT | os.O_TRUNC | os.O_WRONLY)
        try:
            if space == "reserved":
                os.posix_fallocate(fd, 0, len(RECORD) * WRITES)
            elif space == "zeroed":
                os.write(fd, bytes(len(RECORD) * WRITES))
            os.fsync(fd)
            os.lseek(fd, 0, os.SEEK_SET)
            took = []
            for _ in range(WRITES):
                start = time.perf_counter_ns()
                os.write(fd, RECORD)
                os.fdatasync(fd)
                took.append(time.perf_counter_ns() - start)
        finally:
            os.close(fd)
            os.unlink(path)
        took.sort()
        print(f"{space:9} p50 {took[WRITES // 2] / 1000:.1f}  p99 {took[WRITES * 99 // 100] / 1000:.1f}")
