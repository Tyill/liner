# Ошибки и логирование

Этот документ объясняет, как liner сообщает о сбоях: текст в stderr / log hook, коды sync-ошибок на клиенте, возвращаемые значения C и Rust, и как они соотносятся с опциональным status callback.

Жизненный цикл и порядок вызовов — в [using-the-api.md](using-the-api.md). Сбои старта listener внутри `run` — в [store-startup-failure-semantics.md](store-startup-failure-semantics.md).

---

## Куда пишутся человекочитаемые сообщения

Сбои в ядре на Rust часто логируются макросом `print_error!`. Строка выглядит так:

```text
Error <file>:<line>: <message>
```

**Сток по умолчанию:** стандартный поток ошибок (`eprintln!`).

**Опциональный сток:** **процессно-глобальный** log hook.

| Привязка | Установка / сброс |
|----------|-------------------|
| C | `lnr_set_log_cb(lnr_log_cb cb, lnr_uData)` — `cb == NULL` возвращает stderr |
| Rust | `liner_broker::set_log_cb` / `Liner::set_log_callback` |
| Python | `set_log_callback` |

Замечания:

- Hook **один на процесс**, не на клиент. Демоны обычно ставят его один раз при старте.
- Повторный вызов `lnr_set_log_cb` **заменяет** предыдущий колбэк и userdata.
- `lnr_set_log_cb` возвращает **`TRUE`** при корректном вызове (установка или сброс).
- `lnr_set_log_cb` запрещён внутри пользовательского колбэка и пока на любом потоке не завершился другой вызов библиотеки: он вернёт **`FALSE`** и сохранит прежний хук; строка отказа идёт в журнал. Лог-колбэк, который выполняется на потоке библиотеки вне всякого вызова библиотеки, таким вызовом не считается — у него свой отказ: пока он выполняется на другом потоке (включая разбор очереди строк), `lnr_set_log_cb` вернёт **`FALSE`** и сохранит прежний хук, без строки в журнале — повторите после его возврата и освобождайте `udata` прежнего хука только после **`TRUE`**.
- Повторные логи ошибок, вызванные изнутри самого лог-колбэка в том же потоке, обходят колбэк и пишутся напрямую в `stderr` (защита от бесконечной рекурсии). Rust-колбэки с ABI `extern "C"` **не должны паниковать**: начиная с `rustc >= 1.81` раскрутка паники через границу `extern "C"` аварийно завершает процесс ещё до внешнего `catch_unwind`.
- Есть публичный снимок **`lnr_last_error_message`** / `Client::last_error_message` с **голой** строкой деталей (без префикса `Error file:line:`). Пустая строка при `LNR_OK`. Возвращаемый C-указатель валиден до следующего вызова `lnr_last_error_message` **на том же потоке**. В stderr / log hook по-прежнему пишется строка с префиксом.

---

## Коды sync-ошибок (`LNR_OK` / `LNR_ERR_*`)

Каждый клиент хранит **код последней ошибки**, который обновляют синхронные вызовы API. Успешные вызовы ставят **`LNR_OK`**.

| Код | Имя | Типичный случай |
|------|------|-----------------|
| 0 | `LNR_OK` | Успех или сброс после успешного вызова. Также выставляется идемпотентным **`run`** при уже running. |
| 1 | `LNR_ERR_NOT_RUNNING` | `send_to` / `send_all` до `run`, после `stop` или после аварийного завершения рабочего потока (когда `lnr_is_running` возвращает false). |
| 2 | `LNR_ERR_ALREADY_RUNNING` | `set_advertise_addr` во время running. |
| 3 | `LNR_ERR_SELF_TOPIC` | Send или subscribe/unsubscribe на собственный исходный топик. |
| 4 | `LNR_ERR_INTERNAL_TOPIC` | Публичный subscribe/unsubscribe `__#internal_channel`. |
| 5 | `LNR_ERR_NO_ADDR` | У целевого топика нет адресов в кэше/store. |
| 6 | `LNR_ERR_BIND` | Не удалось разрешить строку bind или выполнить TCP `bind`. |
| 7 | `LNR_ERR_STORE` | Сбой операции Redis / SQLite / PostgreSQL. |
| 8 | `LNR_ERR_INVALID_ARG` | Некорректный advertise-адрес; пустой send payload; или send с payload, у которого несжатое кадрированное тело превысило бы `max_message_size` |
| 9 | `LNR_ERR_CLEAR_WHILE_RUNNING` | `clear_stored_messages` / `clear_addresses_of_topic` во время running. |
| 10 | `LNR_ERR_STARTUP` | Сбой старта listener после TCP bind и регистрации в каталоге (mio poll/register/waker или `get_topic_key`). |
| 11 | `LNR_ERR_BUSY` | In-memory очередь sender на пира заполнена (`max_send_queue`). Также `lnr_stop`, `lnr_delete_client` и `lnr_set_status_cb`, вызванные, пока на том же хэндле идёт другой вызов, и `lnr_set_status_cb`, вызванный, пока его колбэк выполняется на другом потоке: повторите после возврата того вызова. |
| 12 | `LNR_ERR_INTERNAL` | Внутренняя ошибка (например, паника Rust, перехваченная на границе C FFI). |

**Доступ**

- C: `lnr_last_error_code` / `lnr_last_error_message` — код `LNR_OK` и `NULL` для null handle
- Rust: `Client::last_error()` / `Client::last_error_message()`
- Python: `last_error_code()` / `last_error_message()`

---

## Исходы C API (`include/liner.h`)

| Ситуация | Типичный результат |
|----------|---------------------|
| Неверный дескриптор клиента (`NULL`) в любой функции с `lnr_hClient` | `FALSE` / `0` / `NULL` по смыслу функции; возможна запись `client was not created` |
| `lnr_new_client_redis` / `lnr_new_client` | `NULL` при сбое: null/некорректные UTF-8 указатели, пустые `unique_name`, `topic`, `localhost` или строка хранилища, либо **хранилище не открылось** (Redis недоступен и т.п.) |
| `lnr_new_client_sqlite` | `NULL` при тех же правилах для указателей/пустых строк или **ошибке открытия SQLite**. |
| `lnr_new_client_postgres` | `NULL` при сбое (нужна сборка с фичей **`postgres`**): null/некорректные указатели, пустые строки или ошибки **подключения / схемы PostgreSQL** |
| `lnr_run` | `TRUE`, если старт прошёл или клиент уже running (`LNR_OK`). `FALSE` + `LNR_ERR_BIND` / `LNR_ERR_STORE` при сбое bind или регистрации. `FALSE` + **`LNR_ERR_STARTUP`**, если после bind не удалось поднять listener (без паники). |
| `lnr_stop` | `TRUE` (идемпотентно) вне пользовательского колбэка, `FALSE` внутри него (`LNR_ERR_INVALID_ARG`). Очищает `published_addr`, сохраняет `bound_listen_addr`. Ставит `LNR_OK`. |
| `lnr_set_advertise_addr` | `TRUE` до `run` (включая сброс через `NULL`/`""`). `FALSE` + `LNR_ERR_ALREADY_RUNNING` во время running; `FALSE` + `LNR_ERR_INVALID_ARG` при плохом адресе. |
| `lnr_last_error_code` | Код последнего sync-вызова для этого клиента; для null handle — `LNR_OK`. |
| `lnr_last_error_message` | Голая строка деталей; пустая при `LNR_OK`; `NULL` при невалидном handle. Указатель валиден до следующего вызова `lnr_last_error_message` на том же потоке. |
| `lnr_version` | Статическая строка `"x.y.z"` из слинкованного крейта. |
| `lnr_set_log_cb` | `TRUE`: ставит или сбрасывает (`cb == NULL`) глобальный sink ошибок. `FALSE` из пользовательского колбэка, пока не завершился другой вызов библиотеки или пока лог-колбэк выполняется на другом потоке (последний отказ не пишется в журнал); ничего не меняется. |
| `lnr_list_addresses` | `TRUE` и ноль или более вызовов `lnr_addr_cb` (пустой топик ⇒ без колбэков). `FALSE` + `LNR_ERR_STORE` при ошибке БД. |
| `lnr_pending_count` | Неотрицательная глубина офлайн-блобов этого sender; `0` если пусто; `-1` при ошибке (тогда смотрите `lnr_last_error_code`). |
| `lnr_pending_by_peer` | `TRUE` + ноль или более вызовов `lnr_pending_cb`; `FALSE` + `LNR_ERR_STORE` при ошибке БД. |
| `lnr_set_max_message_size` / `lnr_set_compress_threshold` | Процессно-глобально. `FALSE` при `bytes == 0`. Лучше задавать до `run`. |
| `lnr_set_max_send_queue` | Процессно-глобальный лимит in-memory очереди на пира; **`0` = без лимита** (по умолчанию). |
| `lnr_set_status_cb` | `TRUE` при валидном handle: регистрирует или снимает (`cb == NULL`) status callback. `FALSE` при null/неизвестном handle, внутри пользовательского колбэка (`LNR_ERR_INVALID_ARG`) или при отказе `LNR_ERR_BUSY` (ниже): тогда ничего не меняется. |
| `lnr_send_to`, `lnr_send_all`, subscribe, refresh, clear, … | `FALSE` при логических или I/O ошибках (включая **`LNR_ERR_BUSY`**); смотрите **`lnr_last_error_code`** / `lnr_last_error_message` и stderr/log hook. |

### Синхронный возврат vs status callback

Эти каналы отвечают на разные вопросы:

| Что | Куда попадает |
|-----|----------------|
| Create / `run` / `send_*` / валидация subscribe / clear / advertise | Сразу **`NULL` / `FALSE`** + **`lnr_last_error_code`**, часто плюс stderr / log hook |
| Peer connect / disconnect / subscribe / unsubscribe (только связанные топики) | Status callback `LNR_PEER_*` |
| Сбой TCP connect / закрытие потока / flush / паника рабочего потока (**sender**) | Status callback `LNR_SENDER_ROUTE_LOST` / `LNR_SENDER_SEND_ERROR` (в том числе сообщение из очереди, топика которого нет в hello-ack пира: `message #N dropped: its topic is not in the peer's hello-ack`), плюс stderr / log hook |
| Синхронная постановка в очередь отклонена из-за переполнения очереди пира | Синхронный **`LNR_ERR_BUSY`** и статус **`LNR_SENDER_BUSY`** (если установлен status callback) |
| `lnr_stop` / `lnr_delete_client` / `lnr_set_status_cb` вызваны из пользовательского колбэка; те же три — пока на том же хэндле идёт другой вызов; `lnr_set_status_cb` — пока его колбэк выполняется на другом потоке | Синхронный **`LNR_ERR_INVALID_ARG`** (из колбэка) или **`LNR_ERR_BUSY`** (вызов в полёте), без статуса; ничего не меняется. `lnr_set_log_cb` из колбэка или пока не завершился другой вызов библиотеки отказывает так же, но у него нет хэндла для кода — строка отказа идёт в журнал. Отказ с `LNR_ERR_BUSY` у этих трёх в журнал не пишется — это сигнал вызывающему повторить; так же не пишется отказ `lnr_set_log_cb`, пока лог-колбэк выполняется на другом потоке |
| Фоновые ошибки хранилища на reconnect/persist (**sender**) | Status callback `LNR_SENDER_STORE_ERROR`, плюс stderr / log hook |
| Фоновые ошибки хранилища на ack/lookup, сбой `poll.poll`, отброшенный кадр (превышен лимит / ошибка декодирования) или паника рабочего потока (**listener**) | Status callback `LNR_LISTENER_STORE_ERROR`, плюс stderr / log hook |

Status callback **не** заменяет sync-коды возврата. Виды событий и фильтр связанных топиков — в [using-the-api.md](using-the-api.md) (*Колбэк статусов / фоновых ошибок*).

---

## Rust `Client` (`liner_broker::client::Client`)

| API | Успех | Сбой |
|-----|---------|---------|
| `Client::new_redis` / `Client::new` | `Some(Client)` | `None`, если store не открылся — **молча** (без `print_error!` на этом пути); проверяйте `None` |
| `Client::new_sqlite` | `Some(Client)` | `None`, если store не открылся (молча) |
| `Client::new_postgres` | `Some(Client)` | `None`, если PostgreSQL не открылся (нужна фича **`postgres`** на этапе компиляции) |
| `run` | `true`, если цикл событий стартовал, или уже running (`ErrorCode::Ok`) | `false` + `Bind` / `Store` / **`Startup`** / … |
| `stop` | `true` (идемпотентно) | N/A для живого клиента |
| `set_advertise_addr` | `true` вне running | `false` + `AlreadyRunning` / `InvalidArg` |
| `set_status_cb` | `true` для живого клиента вне пользовательского колбэка, когда его колбэк вернулся (регистрация или сброс). `false`, ничего не меняется: внутри пользовательского колбэка (`InvalidArg`) или пока колбэк выполняется на другом потоке (`Busy`) — повторите после его возврата | N/A (невалидный handle только через C `lnr_set_status_cb`) |
| `list_addresses` | `Some(rows)`, в том числе пустой | `None` + `Store` |
| `pending_count` | `Some(n)` (`0`, если пусто) | `None` + `Store` |
| `pending_by_peer` | `Some(rows)`, в том числе пустой | `None` + `Store` |
| `last_error` / `last_error_message` | `ErrorCode` / `String` (пустая при `Ok`) | N/A |
| `send_to` / `send_all` | `true`, если путь отправки сообщил успех | `false` + last error (`NotRunning`, `SelfTopic`, `InvalidArg` если payload превышает max framed size, `NoAddr`, `Busy`, `Store`, …) |
| `subscribe` / `unsubscribe` | `true` | `false` + last error |
| `refresh_address_topic` | `true`, если адреса найдены | `false` + `NoAddr` / `Store` |
| `clear_stored_messages` / `clear_addresses_of_topic` | `true` только когда клиент **не** running | `false` + `ClearWhileRunning` или `Store` |

Внутренние ошибки store оборачиваются в `DbError` (строка из Redis или SQLite / `rusqlite`). Там, где клиент проверяет `Result`, они превращаются в `false` / неуспех и **не** паникуют сами по себе в клиентском слое.

---

## Rust-обёртка `Liner` (`liner_broker::Liner`)

`Liner::new` / `Liner::new_sqlite` / `Liner::new_postgres` используют C-конструкторы. Если вернулся null handle, обёртка делает **`panic!`** (`error create client`). Также используется `CString::new(...).unwrap()` — строки со **встроенным NUL**-байтом вызовут панику.

Если нужно непаникующее создание и типизированный `ErrorCode` после sync-вызовов, предпочитайте напрямую **`Client::new_*`**.

---

## Отравление Mutex

В production-коде не используется `Mutex::lock().unwrap()`. Критические пути (обработка внутреннего канала, запуск сессии, сохранение офлайн-очереди, мьютексы клиента и хранилища) восстанавливают отравленный мьютекс через `unwrap_or_else(|e| e.into_inner())` без повторной паники, а C FFI точки входа, корни фоновых потоков и обёртки callback перехватывают паники через `catch_unwind` (с записью в лог и установкой `LNR_ERR_INTERNAL` / `lnr_last_error_message` на клиентских FFI-вызовах, кроме `lnr_delete_client`, `lnr_last_error_code` и `lnr_last_error_message`).

Само отравление мьютекса не связано с «занятостью» Redis/SQLite/Postgres — это признак более ранней паники в процессе. Большинство критических локов восстанавливаются на месте, позволяя штатно остановить и пересоздать клиент; если отравлен внутренний мьютекс `Mempool`, этот пул отказывает в дальнейших аллокациях/освобождениях, чтобы не рисковать повреждением индексов free-list, поэтому рекомендуется остановить и пересоздать клиент.

---

## Итог для production

1. Считайте **`NULL` / `None` / `FALSE`** нормальными режимами сбоя. Читайте **`lnr_last_error_code`** для машинного кода и **stderr** (или log hook) для детальной строки. По желанию регистрируйте **`lnr_set_status_cb`** для peer-событий и фоновых операционных ошибок.
2. **`lnr_run`**, вернувший `FALSE` с **`LNR_ERR_STARTUP`**, означает сбой настройки listener после bind — процесс жив; исправьте конфигурацию / store / ресурсы и повторите.
3. Для максимального контроля над ошибками создания используйте **`Client::new_*` в Rust**, а не `Liner::new` / `Liner::new_sqlite`.
