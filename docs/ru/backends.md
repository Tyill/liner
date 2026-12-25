# Бэкенды хранилища (Redis, SQLite и PostgreSQL)

Все бэкенды реализуют один контракт `Store`, поэтому клиенты, listener и sender ведут себя одинаково на уровне обмена сообщениями.

## Выбор бэкенда

- **Redis** — общая память/диск, несколько хостов. **URL Redis** (например `redis://127.0.0.1/`). Всегда в сборке по умолчанию. Пошагово: [using-redis.md](using-redis.md).
- **SQLite** — один файл, без отдельного сервера. **Путь к файлу** БД.
- **PostgreSQL** — общая SQL-БД (как Redis), опциональная фича **`postgres`**. **URL libpq** (например `postgresql://user:pass@127.0.0.1/liner`). Пошагово: [using-postgres.md](using-postgres.md).

Используйте **`lnr_new_client_redis` / `lnr_new_client_sqlite` / `lnr_new_client_postgres`** (C) или **`Client::new_redis` / `Client::new_sqlite` / `Client::new_postgres`** (Rust). Символы PostgreSQL есть только при сборке с **`--features postgres`**.

## Изолированный SQLite (один файл на процесс)

Во многих схемах **у каждого процесса свой файл SQLite**. Тогда таблицы каталога (`topic_addr`, `topic_key`) **локальны**; они **не** разделяются так, как один **URL Redis**. Sender с пустым локальным каталогом узнаёт топики, адрес и ключ канала пира через **hello-handshake**, а не из заранее заполненного каталога: **каждое** соединение (общий и изолированный SQLite, PostgreSQL, Redis) открывается hello-кадром фиксированного размера (имя, тема и адрес той стороны, что соединяется), слушатель отвечает **hello-ack** по тому же сокету (своё имя, адрес и список своих тем с ключами). Лимиты: имя 64 байта, адрес 64 байта, тема 128 байт. В hello **нет токена и TLS**; узлы, собранные до hello, **не совместимы по сети** с новыми — обновляйте все узлы сети. Пошагово: [using-sqlite.md](using-sqlite.md) (*Hello-handshake*).

- **`add_peer_addr`:** адрес пира, живущего в **другом файле БД** (**`lnr_add_peer_addr`** в C, `Client::add_peer_addr` в Python, `LinerBroker::addPeerAddr` в C++). Только **до `run`** — после вызов падает с **`AlreadyRunning`**; адрес — **`host:port`** с портом **1..=65535**, всего **1..=64 байта** (иначе **`InvalidArg`**); повтор того же адреса игнорируется; адресов может быть несколько. Адрес **сохраняется** в хранилище клиента под его `unique_name`: он настраивается один раз, каждый следующий `run()` клиента с этим именем знает пира по адресу и приветствует его только по требованию (следующий пункт). `del_peer_addr` удаляет адрес (только до `run()`), `list_peer_addrs` читает список (см. [using-sqlite.md](using-sqlite.md)). В **общем** хранилище (один файл SQLite, один Redis, один PostgreSQL на все процессы) он **не нужен**: слушатель сам регистрирует строку `topic_addr`, адрес и ключ читаются из базы.
- **`topic_key` по проводу** должен совпадать со значением в таблице **`topic_key`** для этого топика на **процессе listener**; клиент сохраняет его из hello-ack. Ключ канала **`connection_key`** для нового отправителя выделяет база **слушателя** при регистрации его hello; отправитель хранит очередь под этим ключом. Проверка: SQLite `SELECT k FROM topic_key WHERE topic = ?` в файле пира или Redis **`GET lnr_topic:{topic}:key`** при Redis.
- **Hello по требованию:** если у **`send_to`** / **`send_all`** / **`refresh_address_topic`** теме нет известного адреса, клиент шлёт hello каждому пиру из `add_peer_addr`, который ещё не отвечал; ответ записывает темы и ключи в базу клиента, маршрут открывается, тот же вызов продолжает работу. Выключенный пир — одна ошибка в лог на адрес, вызов возвращает **`NoAddr`** («not found addr for topic …»); при следующем вызове hello шлётся снова, поэтому порядок запуска процессов не важен.
- **Сквозной пример** (два временных файла БД, адрес пира добавлен через `add_peer_addr`): модульные тесты **`isolated_sqlite_two_clients_via_peer_addr`** и **`isolated_sqlite_peer_up_after_sender_run`** (отправитель стартует при выключенном пире, пир поднимается, следующий **`send_to`** проходит) в [`src/client/tests.rs`](../../src/client/tests.rs).
- **`at_least_once_delivery`:** при **одном файле SQLite на процесс** подтверждения listener попадают в **файл получателя**, а sender опрашивает **`conn_mess_number` в своём файле** — они не пересекаются. Предпочтительно **`at_least_once_delivery == false`** для `send_to` / `send_all` в такой схеме, либо **общий** файл БД / Redis, если нужен at-least-once между процессами. Подробности: [using-sqlite.md](using-sqlite.md) (*Общий файл SQLite и изолированные файлы*), [offline-delivery-and-message-numbers.md](offline-delivery-and-message-numbers.md).

Типичные шаги: (1) пир A — **`run`** на своей БД и топике; узнать его анонсируемый адрес (**`published_addr()`**, см. [using-the-api.md](using-the-api.md)); (2) пир B — **`new_sqlite`**, **`add_peer_addr(адрес_A)`**, затем **`run`**; порядок относительно `run` пира A не важен; (3) B — **`send_to`** на топик A: B шлёт hello пиру A, сохраняет темы и ключи из hello-ack, тот же вызов доставляет сообщение.

- **Несколько пиров на изолированных файлах:** прежнее ограничение **one-to-one** ушло вместе с причиной (в старом заранее заполненном каталоге в каждую строку писался ключ **1**). Каждая сторона, которая сама начинает отправлять другой до того, как та ей ответила, добавляет её адрес через **`add_peer_addr`** до **`run`**; сколько адресов добавлено, столько пиров может быть — тестами проверена только пара клиентов. Ручная правка **`connection_key`** / **`conn_sender`** / **`conn_key_map`** не нужна. Подробности: [using-sqlite.md](using-sqlite.md) (*Пиры в других файлах БД: `add_peer_addr`*).

## `unique_name`

Строка `unique_name` идентифицирует экземпляр клиента в хранилище (вместе с топиками и адресами). С **Redis** или **PostgreSQL** пиры используют **один URL** и согласованные данные топик/адрес. С **SQLite** процессы с **одним файлом БД** видят один каталог; **разные файлы** — нет: добавьте адрес пира через **`add_peer_addr`** до **`run`**, остальное заполнит hello-handshake (`topic_addr` / `topic_key`; см. *Изолированный SQLite* выше). Каждому клиенту нужен **уникальный** `unique_name` и своя привязка `localhost`.

## Redis

**Пошаговое использование:** [using-redis.md](using-redis.md).

- Подключение через официальный крейт `redis`: **`Client::open`**, затем **`get_connection`** в `Redis::new`. Если сервер недоступен, **`Client::new_*` возвращает `None`** / в C **`NULL`**.
- Дальнейшие операции могут завершаться **`DbError`** с сообщениями от Redis (таймауты, обрывы и т.д.). Это даёт неуспех API и логи в stderr, не обязательно выход процесса.
- **Префикс ключей, поведение `clear_*`, версия сервера (рекомендуется ≥ 6.2):** [operations-redis-sqlite.md](operations-redis-sqlite.md).

## SQLite

**Пошаговое использование (Rust/C, hello-handshake, `add_peer_addr`, ссылки на модульные тесты):** [using-sqlite.md](using-sqlite.md).

- Открытие через **`rusqlite`** со **встроенным** SQLite (см. `Cargo.toml`).
- При открытии библиотека выставляет **`PRAGMA journal_mode=WAL`**, **`PRAGMA busy_timeout`** **5000 ms** и **`foreign_keys=ON`**.
- **`SQLITE_BUSY`**: SQLite ждёт до busy timeout. Если блокировка так и не получена, операция падает со строкой ошибки из `rusqlite` (как **`DbError`**). Это **не** отдельный таймаут «жизни соединения»; он на каждую операцию, требующую блокировки.
- Несколько процессов или потоков с **одним файлом** конкурируют за блокировку БД; проектируйте нагрузку (мало писателей или сериализация доступа).
- **Операции (резервное копирование, WAL-файлы, `clear_*` в SQLite):** [operations-redis-sqlite.md](operations-redis-sqlite.md).
- **Лимиты памяти / размера сообщений, сжатие:** [capacity-and-limits.md](capacity-and-limits.md).

## PostgreSQL

**Пошаговое использование:** [using-postgres.md](using-postgres.md).

- Фича **`postgres`**, сборка: **`cargo build --features postgres`**.
- Та же **схема таблиц**, что у SQLite; **`lock_timeout`** 5 с.
- **`add_peer_addr` на общем URL не нужен**: слушатель регистрирует `topic_addr` на **`run`** / **`refresh_address_topic`**, каждое соединение открывается hello, как у Redis.
- **Операции:** [operations-redis-sqlite.md](operations-redis-sqlite.md).

## Смешанные развёртывания

**Не** смешивайте Redis, SQLite и PostgreSQL в одной логической сети без намеренной изоляции. Данные не разделяются между бэкендами.

**Постура безопасности (без TLS, границы доверия):** [security-defaults.md](security-defaults.md).

## См. также

- [store-startup-failure-semantics.md](store-startup-failure-semantics.md) — listener/sender разделяют store клиента; `run` возвращает `false` + `LNR_ERR_STARTUP` при сбое listener (без panic).
- [using-the-api.md](using-the-api.md) — bind vs advertise, `published_addr`, stop/restart, интроспекция.
- [routing-and-store-layout.md](routing-and-store-layout.md) — ключи Redis и SQL-таблицы (SQLite / PostgreSQL).
- [operations-redis-sqlite.md](operations-redis-sqlite.md) — политика префикса, `clear_*`, Redis 6.2+, WAL SQLite, заметки по бэкапу PostgreSQL.
