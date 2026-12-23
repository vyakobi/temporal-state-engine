"""Як виправлення часу однієї події змінює історію залежних сутностей."""

from temporal_state_engine import History

DAY = 86_400_000_000


def instant(day: int) -> int:
    """Повертає час початку дня в мікросекундах. День 1 починається в мить 0."""
    return (day - 1) * DAY


def day_number(at: int) -> int:
    return at // DAY + 1


def event(name: str, day: int, active: bool, key: str) -> dict:
    return {
        "event_id": key,
        "operation_id": key,
        "previous": None,
        "entity": name,
        "at": instant(day),
        "sequence": 0,
        "on": active,
    }


def corrected_history() -> History:
    """Записує дві ревізії з однаковою кінцевою межею обчислень."""
    history = History("A", delay_us=5 * DAY)
    start = event("A", 1, True, "start")
    stop = event("A", 10, False, "stop")
    independent = event("D", 2, True, "independent")
    history.commit("original", 0, instant(12), [start, stop, independent])

    # Ідентифікатор події зберігаємо. Нова операція явно вказує,
    # яку версію вона замінює, тому застаріле виправлення не пройде.
    moved = {
        **start,
        "operation_id": "move",
        "previous": start["operation_id"],
        "at": instant(3),
    }
    history.commit("correction", 1, instant(12), [moved])
    return history


def describe(history: History, revision: int) -> None:
    print(f"Ревізія {revision}")
    for name in "ABC":
        for start, end in history.intervals(name, revision):
            print(
                f"  Інтервал активності {name} у днях — [{day_number(start)}, {day_number(end)})"
            )
    pending = history.query("B", instant(4), revision)
    print(
        f"  На четвертий день відомо, що таймер B має спрацювати в день {day_number(pending.deadline)}."
    )
    for name in "BC":
        observation = history.query(name, instant(7), revision)
        status = "активна" if observation.on_since is not None else "неактивна"
        print(f"  На сьомий день сутність {name} {status}.")

    for step in history.trace("B", revision):
        transition = step["transition"]
        if transition and transition["condition"] == "due":
            armed = day_number(step["expired"]["armed"])
            due = day_number(step["at"])
            print(
                f"  B стала активною в день {due}, коли спрацював таймер, запущений у день {armed}."
            )


def main() -> None:
    history = corrected_history()
    for revision in (1, 2):
        describe(history, revision)
    print("Після виправлення")
    for name, work in history.work().items():
        if work["skipped"]:
            print(f"  {name} не залежить від зміни. Використано попередній результат.")
        else:
            days = [day_number(at) for at in work["evaluated"]]
            print(f"  Для {name} повторно перевірено переходи в такі дні — {days}.")
    if not all(history.verify_full(revision) for revision in (1, 2)):
        raise RuntimeError("Виявлено розбіжність із повним відтворенням")
    print("Обидві ревізії збігаються з результатами повного відтворення.")


if __name__ == "__main__":
    main()
