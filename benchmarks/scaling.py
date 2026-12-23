"""Вимірює компіляцію незалежних автоматів і виправлення їхньої історії."""

import argparse
import json
import random
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import psutil
from temporal_state_engine import History, Model

MIB = 1024**2


def elapsed(start):
    return (time.perf_counter_ns() - start) / 1_000_000


def memory():
    info = psutil.Process().memory_info()
    return {
        "rss_mib": info.rss / MIB,
        "private_mib": info.private / MIB if hasattr(info, "private") else None,
        "peak_mib": peak(),
    }


def peak():
    if sys.platform == "win32":
        return psutil.Process().memory_info().peak_wset / MIB
    import resource

    value = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return value / MIB if sys.platform == "darwin" else value / 1024


def fact(name, index, offset):
    key = f"{name}-{index:04}"
    return {
        "event_id": key,
        "operation_id": key,
        "change": {
            "kind": "fact",
            "entity": name,
            "at": 10 * index + offset,
            "sequence": 0,
            "value": index % 2 == 0,
        },
    }


def apply(history, batch):
    start = time.perf_counter_ns()
    history.apply(batch)
    row = {"wall_ms": elapsed(start), **memory()}
    row.update({k: v / 1_000_000 for k, v in history.timing().items()})
    # Значення цих полів — мілісекунди, хоча початковий API повертає наносекунди.
    for key in list(row):
        if key.endswith("_ns"):
            row[key.removesuffix("_ns") + "_ms"] = row.pop(key)
    work = history.work()
    row["evaluated"] = sum(len(item["evaluated"]) for item in work.values())
    row["skipped"] = sum(item["skipped"] for item in work.values())
    return row


def measure(args):
    schema = Model.delayed(3).as_dict()
    prototype = schema["machines"]["A"]
    names = [f"A{i:06}" for i in range(args.machines)]
    schema["machines"] = dict.fromkeys(names, prototype)
    start = time.perf_counter_ns()
    model = Model(schema)
    result = {"model_ms": elapsed(start), "model_memory": memory()}
    del schema
    if args.mode == "compile":
        return result
    start = time.perf_counter_ns()
    history = History.from_model("A", model)
    result["history_ms"] = elapsed(start)
    history.set_workers(1)
    rng = random.Random(731)
    offsets = {name: rng.randrange(4) for name in names}
    length, extra = divmod(args.events, len(names))
    horizon = 10 * (length + bool(extra)) + 5
    start = time.perf_counter_ns()
    changes = [
        fact(name, j, offsets[name])
        for i, name in enumerate(names)
        for j in range(length + (i < extra))
    ]
    result["prepare_ms"] = elapsed(start)
    result["initial"] = apply(
        history,
        {
            "id": "one",
            "parent": 0,
            "horizon": horizon - int(args.mode == "full"),
            "changes": changes,
        },
    )
    del changes
    result["before_correction"] = memory()
    index = max(1, args.events // args.machines) // 2
    moved = fact(names[0], index, offsets[names[0]] + 1)
    moved["previous"] = moved["operation_id"]
    moved["operation_id"] = "move"
    result["correction"] = apply(
        history,
        {
            "id": "two",
            "parent": 1,
            "horizon": horizon,
            "changes": [moved],
        },
    )
    # Незалежне повне відтворення потрібне для перевірки, але не належить
    # до виміряного виклику. На великих даних воно потребує додаткової пам’яті.
    if args.verify and not history.verify_full():
        raise AssertionError("Результат не збігається з повним відтворенням")
    if (
        args.mode == "selective"
        and result["correction"]["skipped"] != args.machines - 1
    ):
        raise AssertionError("Незалежні сутності обчислено повторно")
    start = time.perf_counter_ns()
    del history
    result["close_ms"] = elapsed(start)
    result["closed_memory"] = memory()
    return result


def supervise(args, output):
    cap = min(args.memory_mib, psutil.virtual_memory().available / MIB - 2816)
    if cap < 512:
        raise RuntimeError("Недостатньо вільної пам’яті для окремого запуску")
    command = [
        sys.executable,
        "-I",
        str(Path(__file__).resolve()),
        "--machines",
        str(args.machines),
        "--events",
        str(args.events),
        "--mode",
        args.mode,
        "--child",
        str(output),
    ]
    if args.verify:
        command.append("--verify")
    with subprocess.Popen(command) as child:
        process = psutil.Process(child.pid)
        worker = None
        start = time.monotonic()
        try:
            while child.poll() is None:
                try:
                    # У Windows інтерпретатор venv може запускати дочірній
                    # процес. Стежимо за ним, щоб обмеження охоплювало рушій.
                    if worker is None:
                        worker = next(iter(process.children()), None)
                    info = (worker or process).memory_info()
                except psutil.NoSuchProcess:
                    # Робочий процес уже завершився, але процес запуску
                    # venv ще може передавати його код завершення.
                    child.wait(timeout=10)
                    break
                used = max(info.rss, getattr(info, "private", 0)) / MIB
                if used >= cap or psutil.virtual_memory().available < 2560 * MIB:
                    raise RuntimeError("Досягнуто обмеження оперативної пам’яті")
                if time.monotonic() - start > args.timeout:
                    raise RuntimeError("Перевищено граничний час запуску")
                time.sleep(0.025)
        finally:
            if child.poll() is None:
                if worker is not None and worker.is_running():
                    worker.kill()
                    worker.wait(timeout=10)
                child.kill()
        code = child.wait()
        if code:
            raise RuntimeError(f"Процес вимірювання завершився з кодом {code}")
    return json.loads(output.read_text(encoding="utf8"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--machines", type=int, default=100)
    parser.add_argument("--events", type=int, default=1000)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument(
        "--mode", choices=["compile", "selective", "full"], default="selective"
    )
    parser.add_argument("--memory-mib", type=int, default=3328)
    parser.add_argument("--timeout", type=int, default=180)
    parser.add_argument(
        "--verify",
        action="store_true",
        help="Звірити повне відтворення поза вимірюванням",
    )
    parser.add_argument("--child", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if min(args.machines, args.events, args.repeats, args.timeout, args.memory_mib) < 1:
        parser.error("Кількості та обмеження мають бути додатними")
    if args.child:
        args.child.write_text(json.dumps(measure(args)), encoding="utf8")
        return
    with tempfile.TemporaryDirectory() as folder:
        samples = [
            supervise(args, Path(folder) / f"{i}.json") for i in range(args.repeats)
        ]
    print(
        json.dumps(
            {
                "machines": args.machines,
                "events": args.events,
                "mode": args.mode,
                "runs": len(samples),
                "samples": samples,
                "model_ms": statistics.median(row["model_ms"] for row in samples),
            }
        )
    )


if __name__ == "__main__":
    main()
