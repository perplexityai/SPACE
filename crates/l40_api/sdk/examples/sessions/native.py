"""Lower-bound control: one interpreter, plain objects, same JSON session logic."""

import asyncio
from time import perf_counter_ns as now

from session import Session

ADD = b'{"tool":"add","item":"apple","quantity":2}'


def memory(stage):
    data = {}
    with open("/proc/self/smaps_rollup") as src:
        for line in src:
            key, _, value = line.partition(":")
            if key in ("Pss", "Rss", "Private_Dirty", "Swap"):
                data[key] = int(value.split()[0])
    print(
        f"{stage} KiB: pss={data['Pss']} rss={data['Rss']} dirty={data['Private_Dirty']} swap={data['Swap']}"
    )


def latency(name, samples):
    samples.sort()

    def pct(p):
        return samples[(len(samples) * p + 99) // 100 - 1] / 1000

    print(f"us {name} n={len(samples)} p50={pct(50):.3f} p95={pct(95):.3f}")


async def control():
    sessions, create, first, local, load = [], [], [], [], []
    memory("base")
    for n in range(1, 301):
        start = now()
        s = Session()
        create.append(now() - start)
        for i in range(1, 12):
            start = now()
            result = s.invoke(ADD, None)
            elapsed = now() - start
            (first if i == 1 else local).append(elapsed)
            assert result == f'[{i},"saved",{{"apple":{2 * i}}}]'.encode()
        sessions.append(s)
        if n in (1, 15, 50, 100, 200, 300):
            memory(f"live{n}")
    latency("create", create)
    latency("first", first)
    latency("local", local)
    for s in sessions:
        assert (
            s.invoke(b'{"tool":"quote"}', lambda: {"apple": 125})
            == b'[12,"cents:2750",{"apple":22}]'
        )
    memory("quoted")
    for i, s in enumerate(sessions):
        request = f'{{"tool":"load","state":"{i:04}{"x" * 65_532}"}}'.encode()
        start = now()
        result = s.invoke(request, None)
        load.append(now() - start)
        assert result == b'[13,"loaded",{"apple":22}]'
    for i, s in enumerate(sessions):
        assert (
            s.invoke(b'{"tool":"check"}', None)
            == f'[14,"{i:04}:65536",{{"apple":22}}]'.encode()
        )
    latency("load64k", load)
    memory("state64k")


asyncio.run(control())
