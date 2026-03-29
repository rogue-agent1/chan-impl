#!/usr/bin/env python3
"""chan_impl - Go-style channels with buffered/unbuffered modes and select."""
import threading, queue, time, sys, argparse, random

class Chan:
    def __init__(self, capacity=0):
        self._q = queue.Queue(maxsize=max(capacity, 1))
        self._closed = False
        self._lock = threading.Lock()
        self._unbuffered = capacity == 0

    def send(self, value, timeout=None):
        if self._closed: raise ValueError("send on closed channel")
        self._q.put(value, timeout=timeout)

    def recv(self, timeout=None):
        try:
            return self._q.get(timeout=timeout), True
        except queue.Empty:
            if self._closed: return None, False
            raise TimeoutError("recv timeout")

    def close(self):
        with self._lock:
            self._closed = True

    @property
    def closed(self): return self._closed

    def __iter__(self):
        while True:
            try:
                val, ok = self.recv(timeout=0.1)
                if not ok: break
                yield val
            except TimeoutError:
                if self._closed: break

def select(*cases, default=None, timeout=None):
    """Select from multiple channel operations. cases: list of (chan, 'recv') or (chan, 'send', val)"""
    deadline = time.time() + timeout if timeout else None
    indices = list(range(len(cases)))
    while True:
        random.shuffle(indices)
        for i in indices:
            case = cases[i]
            ch = case[0]
            if case[1] == "recv":
                try:
                    val, ok = ch.recv(timeout=0)
                    return i, val
                except (TimeoutError, queue.Empty):
                    pass
            elif case[1] == "send":
                try:
                    ch.send(case[2], timeout=0)
                    return i, None
                except (queue.Full, ValueError):
                    pass
        if default is not None:
            return -1, default
        if deadline and time.time() >= deadline:
            return -1, None
        time.sleep(0.001)

def demo():
    ch = Chan(5)
    done = Chan(1)

    def producer():
        for i in range(10):
            ch.send(i)
            time.sleep(0.01)
        ch.close()

    def consumer():
        received = []
        for val in ch:
            received.append(val)
        print(f"Received: {received}")
        done.send(True)

    threading.Thread(target=producer).start()
    threading.Thread(target=consumer).start()
    done.recv()

    # Select demo
    ch1, ch2 = Chan(1), Chan(1)
    def send_delayed(c, v, delay):
        time.sleep(delay)
        c.send(v)
    threading.Thread(target=send_delayed, args=(ch1, "from ch1", 0.05)).start()
    threading.Thread(target=send_delayed, args=(ch2, "from ch2", 0.02)).start()
    idx, val = select((ch1, "recv"), (ch2, "recv"), timeout=1)
    print(f"Select got: case {idx} = {val}")

def main():
    p = argparse.ArgumentParser(description="Go-style channels")
    p.add_argument("--demo", action="store_true")
    args = p.parse_args()
    if args.demo: demo()
    else: p.print_help()

if __name__ == "__main__":
    main()
