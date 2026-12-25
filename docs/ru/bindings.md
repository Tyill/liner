# Привязки Python и C++ (поверх C API)

**Контракт** для нативного кода — это **`include/liner.h`** плюс **`cdylib`**, получаемый командой **`cargo build --release`**. Поставляемые слои **Python** и **C++** — **примеры**: они тонко оборачивают подмножество C API. Считайте их отправной точкой, а не вторым источником истины по символам.

По семантике жизненного цикла (`run`, `stop`, advertise, last error, интроспекция, лимиты) опирайтесь на [using-the-api.md](using-the-api.md) и [errors-and-logging.md](errors-and-logging.md), а не на догадки по именам методов обёртки.

## Сначала соберите разделяемую библиотеку

См. [c-api-compatibility-and-build.md](c-api-compatibility-and-build.md). После release-сборки библиотека лежит в **`target/release/`** (имя зависит от ОС, например `libliner_broker.so` для Linux GNU).

## C++

- **Заголовок:** компилируйте с **`include/liner.h`**. Пример класса подключает его через **`cpp/liner_broker.h`** (`#include "../include/liner.h"`).
- **Строка линковки (пример Unix):** в **`cpp/Makefile`** используется  
  `-L ../target/release -lliner_broker`  
  и сборка каждого `*.cpp` рядом с Makefile. Запускайте **`make`** из **`cpp/`** после `cargo build --release`.
- **Windows:** следуйте правилам вашего тулчейна для линковки DLL / import library **`liner_broker`** из `target/release` (флаги отличаются от `g++` на Linux); см. документ о совместимости.
- **Строки:** `std::string`, передаваемые как `.c_str()`, не должны содержать встроенных **NUL**; топики и адреса — C-строки.
- **Хранилища:** `LinerBroker` предоставляет фабрики **`createRedis`** (`lnr_new_client_redis`), **`createSqlite`** (`lnr_new_client_sqlite`, с необязательным `receiversJson`, по умолчанию пустая строка / `NULL`) и **`createPostgres`** (`lnr_new_client_postgres`). Передавайте пустую строку или **`"[]"`** для `receiversJson`, если каталог уже есть в файле SQLite. Полный разбор: [using-sqlite.md](using-sqlite.md), [using-postgres.md](using-postgres.md).
- **`sendTo` / `sendAll`:** обёртка пробрасывает **`at_least_once_delivery`** в C API (необязательный третий аргумент C++, по умолчанию **`true`**). Используйте **`false`**, если у каждого процесса свой файл SQLite и ack не разделяются — см. [using-sqlite.md](using-sqlite.md) (*Общий файл SQLite и изолированные файлы*).
- **Жизненный цикл:** `LinerBroker` владеет `lnr_hClient` (некопируемый, перемещаемый) и вызывает **`lnr_delete_client`** в деструкторе и при move-присваивании. Без ожидания и повторов: если библиотека отказывает в удалении — на том же handle идёт другой вызов (`LNR_ERR_BUSY`) либо вызов идёт из пользовательского колбэка на этом потоке, в том числе другого клиента (`LNR_ERR_INVALID_ARG`), — деструктор выводит код и текст ошибки в stderr и завершает процесс через `std::terminate()`. Не уничтожайте, не перемещайте и не перезаписывайте объект из пользовательского колбэка и пока на нём идёт другой вызов. Предпочтительно явный **`stop`** / **`lnr_stop`** перед уничтожением, если нужно сбросить состояние / перезапустить на том же handle. Не уничтожайте объект, пока на другом потоке логически активен **`lnr_run`**, если не согласовали остановку. **`run`** и **`setStatusCallback`** одного объекта берут общий мьютекс без ожидания и держат его до конца своего вызова библиотеки: пока на любом потоке идёт другой из этих двух вызовов того же объекта, вызов сразу возвращает `false`, не обращаясь к библиотеке (последняя ошибка остаётся прежней). Вызывайте **`run`** / **`lnr_run`** до **`sendTo`** / **`sendAll`**; см. [using-the-api.md](using-the-api.md).
- **Аддитивные C-хелперы (1.4.0):** если пример класса их ещё не оборачивает, вызывайте напрямую из `liner.h`: `lnr_last_error_code`, `lnr_set_advertise_addr`, `lnr_stop`, `lnr_is_running`, геттеры (`lnr_bound_listen_addr`, `lnr_published_addr`), `lnr_set_log_cb`, `lnr_list_addresses`, `lnr_pending_count`, сеттеры/геттеры размеров. Список символов: [c-api-compatibility-and-build.md](c-api-compatibility-and-build.md).

## Python

- **Загрузите библиотеку один раз:** `liner.loadLib(path)` должен выполниться до создания **`liner.Client`**. `path` — полный путь к разделяемой библиотеке (`.so` / `.dylib` / `.dll`), не имя Rust-крейта.
- **Поставляемый `python/liner.py`:** **`Client`** / **`new_redis`** используют **`lnr_new_client_redis`**; **`new_sqlite`** вызывает **`lnr_new_client_sqlite`** (четыре строки: имя, тема, адрес привязки, путь к БД); **`new_postgres`** вызывает **`lnr_new_client_postgres`** (четыре строки, общий URL — библиотека должна быть собрана с **`--features postgres`**). См. [using-sqlite.md](using-sqlite.md) и [using-postgres.md](using-postgres.md).
- **Завершение:** **`Client.close()`** вызывает **`lnr_delete_client`** один раз, без ожидания: из пользовательского колбэка или пока на handle идёт другой вызов (`ERR_BUSY`) удаление отказано, и `close()` сразу возвращается. Тогда он сохраняет handle и `ctypes`-трамплины до следующего `close()` любого клиента или до выхода из интерпретатора — там удаление пробуется ещё раз; до этого клиент работает, но его коллбеки отключены, и в закрытый объект ничего не доставляется. Предпочтительно **`with Client(...) as c:`**, чтобы `close` выполнился детерминированно при выходе. `close()` можно вызывать и из лог-колбэка, поднятого на потоке `run()`. Используйте **`stop()`**, когда нужно снять регистрацию и дождаться потоков без уничтожения handle (после этого снова допустимы `clear_*` / `run`). `stop()` из пользовательского колбэка запрещён: он возвращает `False` с `last_error_code() == ERR_INVALID_ARG`, и клиент продолжает работать. Пока на handle идёт другой вызов, `stop()` и `set_status_callback()` сразу возвращают `False` с `last_error_code() == ERR_BUSY`, текущий статусный коллбек сохраняется; ничего не ждёт и не повторяется. Как страховка от висящих колбэков при потере объекта без `close()`, `python/liner.py` также закрывает handle в `__del__` (handle, чьё удаление отказано — из любого пользовательского колбэка, `receive_cb`, `status_cb` или log-колбэка, либо пока на нём идёт другой вызов, — ждёт следующего `close()` или выхода из интерпретатора) и при выходе интерпретатора через `atexit`.
- **Новые хелперы в примере `Client`:** `last_error_code`, `set_advertise_addr`, `add_peer_addr` (пир в другом файле БД, до `run`; адрес сохраняется в хранилище под `unique_name` клиента), `del_peer_addr`, `list_peer_addrs`, `stop`, `is_running`, `bound_listen_addr`, `published_addr`, `list_addresses`, `pending_count`. На уровне модуля: `set_log_callback`, `set_max_message_size` / `get_max_message_size`, `set_compress_threshold` / `get_compress_threshold`.
- **Колбэки:** `run` устанавливает колбэк **`CFUNCTYPE`**, сохранённый в **`self.recvCBack_`**, чтобы его не собрал GC, пока Rust может вызывать его. `loadLib` настраивает `argtypes`/`restype` один раз под блокировкой, а установка/снятие колбэков клиента (`run`, `set_status_callback`, `stop`, `close`) сериализованы внутренней блокировкой. Держите колбэки **короткими**; тяжёлая работа может задержать I/O внутри библиотеки. То же для status- и log-колбэков.
- **Потоки:** библиотека выполняет работу listener/sender на своих потоках; колбэки приёма могут вызываться с этих путей. Избегайте рекурсивного вызова того же **`Client`** из колбэка способом, который может привести к **взаимной блокировке** с вашими блокировками. При необходимости ставьте работу в очередь другому потоку.
- **Данные:** в примере `send_to` / `send_all` используют **`bytearray`**; другие типы буферов могут потребовать копирования в форму, которую ctypes может закрепить на время вызова.
- **`at_least_once_delivery`:** необязательный третий аргумент **`send_to`** / **`send_all`** (по умолчанию **`True`**). Установите **`False`** для отправок между пирами, когда у каждого процесса **свой** путь SQLite; иначе sender может держать неподтверждённый трафик в RAM (то же правило, что в C / Rust — [using-sqlite.md](using-sqlite.md)).

## Синхронизация привязок с библиотекой

При обновлении **`liner_broker`** пересоберите `cdylib`, обновите **`include/liner.h`** в своём дереве и перезапустите тесты. Ожидания по ABI и аддитивный список символов для **1.4.0** — в [c-api-compatibility-and-build.md](c-api-compatibility-and-build.md).

## См. также

- [using-the-api.md](using-the-api.md) — порядок `run` / `stop`, advertise, интроспекция, заметки о потоках.
- [errors-and-logging.md](errors-and-logging.md) — `NULL` / `FALSE`, коды last-error, log hook.
- [troubleshooting.md](troubleshooting.md) — краткий указатель по симптомам.
