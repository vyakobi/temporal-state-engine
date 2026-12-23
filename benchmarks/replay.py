"""Вимірює час і пам’ять окремих процесів на однакових наборах вхідних подій."""

import argparse
import json
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import time
from contextlib import closing
from pathlib import Path

import psutil
from temporal_state_engine import History, Model


def peak_rss():
    """Найбільший обсяг фізичної пам’яті процесу за весь час роботи, у байтах."""
    if sys.platform == "win32":
        return psutil.Process().memory_info().peak_wset
    import resource

    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return peak if sys.platform == "darwin" else peak * 1024


def fact(name, index, *, move=False):
    key = f"{name}-{index}"
    return {
        "operation_id": "move" if move else key,
        "event_id": key,
        "previous": key if move else None,
        "change": {
            "kind": "fact",
            "entity": name,
            "at": 10 * index + int(move),
            "sequence": 0,
            "value": index % 2 == 0,
        },
    }


def size(directory):
    return sum(file.stat().st_size for file in directory.iterdir() if file.is_file())


def elapsed_ms(start):
    return (time.perf_counter_ns() - start) / 1_000_000


def staged_growth(path, history, update):
    # Зупиняємо лише останню транзакцію в окремій тимчасовій базі.
    # Вимірюємо файли з уже зафіксованою, але ще невидимою ревізією.
    with closing(sqlite3.connect(path)) as db:
        db.execute("""
            CREATE TRIGGER pause_publication BEFORE UPDATE OF head ON history
            BEGIN
                SELECT RAISE(ABORT, 'Зупинка перед публікацією');
            END
        """)
        db.commit()
        db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchall()
        before = size(path.parent)
        try:
            history.apply(update)
        except ValueError:
            pass
        else:
            raise AssertionError("Очікувався відкат транзакції")
        pending = db.execute(
            "SELECT revision FROM manifests WHERE complete = 0"
        ).fetchall()
        if pending != [(2,)] or history.head != 1:
            raise AssertionError("Не вдалося відокремити підготовлені дані")
        return size(path.parent) - before


def measure(count, workers, mode, directory):
    path = directory / "history.db"
    durable = mode in ("sqlite", "staging")
    history = (
        History.open_sqlite(path, "A", Model.delayed(5)) if durable else History("A", 5)
    )
    history.set_workers(workers)
    # A і D перемикаються одночасно. Усі таймери спрацьовують до обох
    # меж періоду. Різниця в одну мікросекунду примушує рушій у режимі
    # full відтворити той самий виправлений набір без контрольних точок.
    horizon = count * 10
    original = [fact(name, index) for index in range(count) for name in "AD"]
    batch = {
        "id": "one",
        "parent": 0,
        "horizon": horizon - int(mode == "full"),
        "changes": original,
    }
    start = time.perf_counter_ns()
    history.apply(batch)
    initial_ms = elapsed_ms(start)
    initial_bytes = size(directory)
    del batch, original
    update = {
        "id": "two",
        "parent": 1,
        "horizon": horizon,
        "changes": [fact("A", count // 2, move=True)],
    }
    if mode == "staging":
        return {"staged_bytes": staged_growth(path, history, update)}

    start = time.perf_counter_ns()
    history.apply(update)
    wall_ms = elapsed_ms(start)
    peak = peak_rss()
    timing = history.timing()
    work = history.work()
    evaluations = sum(len(item["evaluated"]) for item in work.values())
    # A та D отримують по count записів. B перевіряє ще count / 2
    # таймерів. C бачить усі переходи B, зокрема в стан очікування.
    if mode == "full" and evaluations != 5 * count:
        raise AssertionError(
            "Кількість кроків повного відтворення не збігається з очікуваною"
        )
    if mode != "full" and not work["D"]["skipped"]:
        raise AssertionError("Незалежну сутність обчислено повторно")
    if not history.verify_full():
        raise AssertionError("Відтворені стани відрізняються")
    metrics = {
        "initial_ms": initial_ms,
        "correction_ms": wall_ms,
        "peak_bytes": peak,
        "evaluations": evaluations,
        "reused": sum(item["reused_suffix"] for item in work.values()),
        "skipped": sum(item["skipped"] for item in work.values()),
        **{k.removesuffix("_ns") + "_ms": v / 1_000_000 for k, v in timing.items()},
    }
    if durable:
        metrics.update(initial_bytes=initial_bytes, live_bytes=size(directory))
        del history
        metrics["closed_bytes"] = size(directory)
        start = time.perf_counter_ns()
        recovered = History.open_sqlite(path, "A", Model.delayed(5))
        metrics["reopen_ms"] = elapsed_ms(start)
        if recovered.head != 2 or not recovered.verify_full():
            raise AssertionError("Не вдалося відновити опубліковану ревізію")
    return metrics


def run(count, workers, mode, repeats):
    samples = []
    for _ in range(repeats):
        output = subprocess.check_output(
            [
                sys.executable,
                "-I",
                __file__,
                "--count",
                str(count),
                "--workers",
                str(workers),
                "--mode",
                mode,
                "--child",
            ]
        )
        samples.append(json.loads(output))
    result = {"events": count * 2, "workers": workers, "mode": mode, "runs": repeats}
    ranges = {}
    for key in samples[0]:
        values = [sample[key] for sample in samples]
        result[key] = round(statistics.median(values), 4)
        ranges[key] = [min(values), max(values)]
    result["ranges"] = ranges
    print(json.dumps(result), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--count",
        type=int,
        default=1000,
        help="Кількість подій для кожного входу, кратна чотирьом",
    )
    parser.add_argument(
        "--workers", type=int, default=1, help="Кількість робочих потоків"
    )
    parser.add_argument(
        "--repeats", type=int, default=3, help="Кількість окремих запусків"
    )
    parser.add_argument(
        "--mode",
        choices=["full", "selective", "sqlite", "staging"],
        default="selective",
        help="Режим вимірювання",
    )
    parser.add_argument("--child", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.count < 4 or args.count % 4 or min(args.workers, args.repeats) < 1:
        parser.error("Перевірте кількість подій, потоків і запусків")
    if args.child:
        with tempfile.TemporaryDirectory() as folder:
            print(
                json.dumps(measure(args.count, args.workers, args.mode, Path(folder)))
            )
    else:
        run(args.count, args.workers, args.mode, args.repeats)


if __name__ == "__main__":
    main()
