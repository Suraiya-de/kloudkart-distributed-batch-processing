# Background sampler: records the child's RSS and the container's memory every 250 ms until stopped.
from __future__ import annotations  # lets annotations be evaluated lazily

import threading  # the sampler runs in its own thread
import time  # timestamps and the sampling pause

from .cgroup import _read, _rss_tree  # cgroup file reader and process-tree RSS


class Sampler:  # holds the samples and the peak RSS seen while the child runs
    def __init__(self, child, t0: float):  # child is the Popen object, t0 the start time of the run
        """Sets up the sampler for a child process: start time, peak RSS, sample list, stop flag and thread."""
        self.child = child  # process being watched
        self.t0 = t0  # run start, so samples carry seconds since the start
        self.peak_rss = 0  # highest resident size seen, bytes
        self.samples: list = []  # (seconds, child rss, cgroup memory.current) tuples
        self.stop = threading.Event()  # set to tell the thread to finish
        self.th = threading.Thread(target=self.sample, daemon=True)  # the sampling thread

    def sample(self):  # thread body: sample until asked to stop
        """Loops four times a second storing child RSS and container memory, until told to stop."""
        while not self.stop.is_set():  # loop until the child has finished
            rss = _rss_tree(self.child.pid)  # resident bytes of the child and its children
            self.peak_rss = max(self.peak_rss, rss)  # remember the highest value
            cur = _read("memory.current")  # the container's current memory use
            self.samples.append((round(time.time() - self.t0, 2), rss, int(cur) if cur else None))  # store one sample
            time.sleep(0.25)  # sample four times a second

    def start(self):  # begins sampling
        """Starts the background sampling thread."""
        self.th.start()  # launch the thread

    def finish(self):  # stops sampling and waits for the thread
        """Tells the sampling thread to stop and waits for it to end."""
        self.stop.set()  # ask the loop to end
        self.th.join()  # wait for the last sample to be stored
