"""Обмін змінами, знімками та результатами між SQL Server і рушієм станів."""

import json
import re
from collections.abc import Iterable, Mapping

from pymssql import Connection
from temporal_state_engine import History


def _unique_fields(pairs: list[tuple[str, object]]) -> dict[str, object]:
    # Декодер передає пари для кожного об’єкта, зокрема для умов у правилах.
    # Після перетворення на словник помітити повторну назву вже неможливо.
    fields = {}
    for name, value in pairs:
        if name in fields:
            raise ValueError(f"Назва поля «{name}» повторюється в об’єкті JSON")
        fields[name] = value
    return fields


def read_changes(connection: Connection, query: str, params: tuple = ()) -> list[dict]:
    """Читає операції за запитом із параметрами й повертає список для поля changes.

    Запит має повертати operation_id, event_id, previous і текст JSON у change_json.
    Ідентифікатори надає джерело. Одна операція завжди має той самий вміст.
    Якщо назва поля повторюється в одному об’єкті JSON, метод відхиляє весь набір.
    """
    with connection.cursor(as_dict=True) as cursor:
        cursor.execute(query, params)
        return [
            {
                "operation_id": row["operation_id"],
                "event_id": row["event_id"],
                "previous": row["previous"],
                "change": json.loads(
                    row["change_json"], object_pairs_hook=_unique_fields
                ),
            }
            for row in cursor
        ]


def read_snapshot(
    connection: Connection, query: str, params: tuple = ()
) -> dict[str, bool | int]:
    """Читає по одному значенню value для кожної назви entity на обрану мить."""
    values = {}
    with connection.cursor(as_dict=True) as cursor:
        cursor.execute(query, params)
        for row in cursor:
            name, value = row["entity"], row["value"]
            if not isinstance(name, str) or not name or name in values:
                raise ValueError("Назва сутності порожня, хибна або повторюється")
            if type(value) not in (bool, int):
                raise ValueError("Очікується логічне значення або ціле число")
            values[name] = value
    return values


def snapshot_changes(
    source: str,
    at: int,
    current: Mapping[str, bool | int],
    previous: Mapping[str, bool | int] | None = None,
) -> list[dict]:
    """Перетворює повні знімки з однаковим складом сутностей на вхідні події.

    Перший знімок задає всі значення. Наступні фіксують спостережені зміни
    в мить at. Проміжні події відновити неможливо. Для виправлення вже
    записаної події передайте явну операцію з посиланням на попередню версію.
    """
    if not isinstance(source, str) or not source or type(at) is not int:
        raise ValueError("Укажіть назву джерела й час знімка в мікросекундах")
    if previous is not None and current.keys() != previous.keys():
        raise ValueError("Склад сутностей у знімках має збігатися")
    changes = []
    for name, value in current.items():
        if not isinstance(name, str) or not name or type(value) not in (bool, int):
            raise ValueError("Хибна назва сутності або значення у знімку")
        if previous is not None:
            if type(previous[name]) is not type(value):
                raise ValueError("Тип значення у знімку змінився")
            if previous[name] == value:
                continue
        # Масив JSON однозначно розділяє складові ключа, навіть якщо
        # назва сутності містить лапки чи розділові знаки.
        key = json.dumps([source, at, name], ensure_ascii=False, separators=(",", ":"))
        changes.append(
            {
                "operation_id": key,
                "event_id": key,
                "previous": None,
                "change": {
                    "kind": "fact",
                    "entity": name,
                    "at": at,
                    "sequence": 0,
                    "value": value,
                },
            }
        )
    return changes


def _table(name: str) -> str:
    if not re.fullmatch(r"(?:[A-Za-z_][A-Za-z0-9_]*\.)?#?[A-Za-z_][A-Za-z0-9_]*", name):
        raise ValueError("Укажіть назву таблиці або схему й назву таблиці")
    return ".".join(f"[{part}]" for part in name.split("."))


def create_results(connection: Connection, table: str) -> None:
    """Створює таблицю результатів у поточній транзакції з’єднання."""
    with connection.cursor() as cursor:
        cursor.execute(f"""
            CREATE TABLE {_table(table)} (
                history_id VARBINARY(400) NOT NULL,
                revision   BIGINT NOT NULL,
                entity     VARBINARY(400) NOT NULL,
                payload    NVARCHAR(MAX) NOT NULL,
                PRIMARY KEY (history_id, revision, entity)
            )
        """)


def _key(text: str) -> str:
    # Двійковий ключ зберігає регістр літер та кінцеві пробіли незалежно
    # від правил порівняння рядків у базі отримувача.
    encoded = text.encode("utf-8")
    if not 1 <= len(encoded) <= 400:
        raise ValueError(
            "Довжина ключа в кодуванні UTF-8 має становити від 1 до 400 байтів"
        )
    return encoded.hex()


def deliver(
    connection: Connection,
    table: str,
    history: History,
    revision: int,
    entities: Iterable[str],
) -> int:
    """Записує інтервали й пояснення обраної ревізії. Повертає кількість нових рядків.

    Використовуйте окреме з’єднання з вимкненою автоматичною фіксацією.
    Функція фіксує або скасовує транзакцію цього з’єднання. Повторне
    надсилання однакових даних безпечне й не змінює історії рушія.
    """
    target = _table(table)
    inserted = 0
    try:
        with connection.cursor() as cursor:
            cursor.execute("SELECT @@TRANCOUNT")
            if not cursor.fetchone()[0]:
                raise ValueError("Відкрийте транзакцію для запису результатів")
            for name in sorted(set(entities)):
                key = (_key(history.id), revision, _key(name))
                payload = json.dumps(
                    {
                        "intervals": history.intervals(name, revision),
                        "trace": history.trace(name, revision),
                    },
                    sort_keys=True,
                    separators=(",", ":"),
                )
                # Блокування діапазону ключів діє до фіксації транзакції.
                # Повторна спроба не може перезаписати чужий результат.
                cursor.execute(
                    f"""
                    SELECT payload
                    FROM {target} WITH (UPDLOCK, HOLDLOCK)
                    WHERE history_id = CONVERT(VARBINARY(400), %s, 2)
                      AND revision = %s
                      AND entity = CONVERT(VARBINARY(400), %s, 2)
                    """,
                    key,
                )
                row = cursor.fetchone()
                if row is None:
                    cursor.execute(
                        f"""
                        INSERT INTO {target} (history_id, revision, entity, payload)
                        VALUES (
                            CONVERT(VARBINARY(400), %s, 2),
                            %s,
                            CONVERT(VARBINARY(400), %s, 2),
                            %s
                        )
                        """,
                        (*key, payload),
                    )
                    inserted += 1
                elif row[0] != payload:
                    raise ValueError("За цим ключем уже збережено інший результат")
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    return inserted
