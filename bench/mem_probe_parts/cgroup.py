# Readers for the container's cgroup counters and for the resident memory of a process tree.
from __future__ import annotations  # lets the annotations below be evaluated lazily

import os  # sysconf gives the page size used to convert pages to bytes
from pathlib import Path  # path objects for cgroup and /proc files

CG = Path("/sys/fs/cgroup")  # where the container's memory counters are exposed


def _read(name: str) -> str | None:  # returns one cgroup file's text, or None if it is missing
    """Returns the text of one container cgroup file, or None if the file is missing or unreadable."""
    try:  # the file may not exist (other cgroup layouts)
        return (CG / name).read_text().strip()  # file contents without the trailing newline
    except OSError:  # missing or unreadable counter
        return None  # callers treat None as "not available"


def _events() -> dict[str, int]:  # parses memory.events (such as oom_kill) into a dict of counters
    """Parses the cgroup memory.events file into a dict of counters such as oom_kill, empty if the file is missing."""
    raw = _read("memory.events") or ""  # empty text when the file is absent
    return {k: int(v) for k, v in (line.split() for line in raw.splitlines())}  # "name value" lines become name -> int


def _rss_tree(pid: int) -> int:  # RSS of a process and its children, bytes
    """Returns the resident memory in bytes of a process and all its child processes, counting what it can read."""
    total = 0  # running sum of resident bytes
    try:  # processes can vanish while we walk the tree
        kids = Path(f"/proc/{pid}/task/{pid}/children").read_text().split()  # pids of the direct children
        total += int(Path(f"/proc/{pid}/statm").read_text().split()[1]) * os.sysconf("SC_PAGE_SIZE")  # resident pages x page size
        for k in kids:  # add each child's own tree
            total += _rss_tree(int(k))  # recurse into the child
    except OSError:  # the process exited meanwhile
        pass  # keep whatever was summed so far
    return total  # resident bytes of the whole tree
