# Маршрутизация и раскладка хранилища (для операторов)

Поведение **топиков / доставки / ошибок** без внутренностей хранилища — [behavior-topics-delivery-and-errors.md](behavior-topics-delivery-and-errors.md).

Этот документ для **отладки в продакшене**: что пишется в **Redis** или **SQLite**, как **топики** сопоставляются с **TCP-адресами**, как **ключи соединения** связаны с **офлайн-очередями**. Поведение общее для бэкендов, если не оговорено иное.

## Понятия

| Понятие | Смысл |
|---------|--------|
| **`unique_name`** | Стабильная строковая идентичность **экземпляра клиента** (на процесс). Используется в ключах хранилища и в составном id канала sender–listener. |
| **`source_topic`** | **Текущий топик** клиента (переданный при создании / `set_source_topic`). |
| **`localhost` (строка bind)** | **TCP listen-адрес**, к которому этот процесс привязывается (например `127.0.0.1:2255` или `0.0.0.0:0`). Хранится на клиенте как строка bind; advertise её не перезаписывает. |
| **Опубликованный / advertise-адрес** | Строка, записываемая в каталог топиков для подключения пиров. По умолчанию — bound listen-адрес после `run`; опциональный `set_advertise_addr` переопределяет его (порт `0` подставляется из реального bind). Доступен как `published_addr`, пока клиент зарегистрирован. |
| **Топик (строка)** | Логическое имя, которым пользуются пиры (`send_to("other_topic", …)`). |
| **Адрес listener’а** | **Достижимый TCP endpoint** другого клиента, берётся из хранилища при отправке (поле опубликованного каталога). |

## Как работает маршрутизация (высокий уровень)

1. **Каталог: топик → TCP-адреса**  
   Когда клиент регистрирует топик (`regist_topic`), хранилище фиксирует отображение: **имя топика → (опубликованный адрес → `unique_name` этого клиента)**. Опубликованный адрес — строка advertise, если задана, иначе bound listen-адрес.  
   Sender’ы разрешают целевой топик через **`get_addresses_of_topic`**, затем открывают **TCP** к этим адресам. Несколько адресов под одним топиком означают несколько реплик; Rust-клиент **round-robin** по ним (`last_send_index`).  
   Операторы также могут вызвать **`list_addresses(topic)`** / `get_topic_directory`, чтобы прочитать пары `(addr, unique_name)` без отправки.

2. **Кто на другом конце**  
   Для каждого адреса listener’а sender вызывает **`get_listener_unique_name(destination_topic, addr)`**, чтобы узнать **`unique_name` listener’а**. Это имя входит в **композит**, по которому выделяется стабильный целочисленный **`connection_key`** для пары sender–listener.

3. **После успешного TCP connect**  
   Sender сохраняет **`save_listener_for_sender(addr, listener_topic)`**, чтобы после рестарта можно было **`get_listeners_of_sender`** и снова подключиться к тем же пирам.

4. **Устаревший кэш адресов**  
   Клиент кэширует адреса по топику в памяти. Пока пиры работают, **внутренний канал** (`__#internal_channel`) обновляет кэш при connect/disconnect/subscribe/unsubscribe. **`refresh_address_topic`** — принудительное чтение из store (смена порта, гонки, подписка до `run`) — см. [using-the-api.md](using-the-api.md). После рестарта слушателя на том же адресе доставка живого сообщения может задерживаться до ~20 с (при неудачном connect `drain_failed_addrs()` сразу очищает `failed_addrs`: если у темы был один адрес, тема удаляется из `address_topic` и на следующем `send_to` снова читается из store; если адресов несколько, упавший адрес переносится в `lost_routes` и исключён из `route.addrs` до `refresh_address_topic` или события переподключения).

5. **Порядок в SQLite**  
   Адреса для топика читаются **`ORDER BY addr ASC`**, что влияет на порядок round-robin. В Redis используется порядок **`HGETALL`** (на порядок для операций не полагайтесь).

---

## Справочник ключей Redis

Все ключи с буквальным префиксом **`lnr_`**. Плейсхолдеры:

- `{topic}` — строка топика  
- `{localhost}` — строка bind как **имя поля** hash  
- `{unique}` — `unique_name` клиента  
- `{source_topic}` — топик sender’а  
- `{listener_name}` — **`unique_name` listener’а** (из каталога топика)  
- `{composite}` — строка `"{unique}:{source_topic}:{listener_name}"` (три компонента через двоеточие)  
- `{connection_key}` — десятичная строка целочисленного id  
- `{sender_key}` — строка `"{unique}:{source_topic}"` (два компонента)

| Ключ / шаблон | Тип | Назначение |
|---------------|-----|------------|
| `lnr_topic:{topic}:addr` | **HASH** поле → значение | Имя поля = строка bind **`localhost`** регистранта; значение = **`unique_name`** этого клиента. Каталог, кто слушает под `topic`. |
| `lnr_topic:{topic}:key` | **STRING** (int) | Стабильный небольшой целочисленный **ключ топика** для кодирования по проводу / подписок. |
| `lnr_unique_key` | **STRING** (счётчик) | Глобальный **`INCR`** для новых числовых id (`connection_key`, ключ топика). |
| `lnr_connection:{composite}:key` | **STRING** (int) | Отображает **`{unique}:{source_topic}:{listener_name}`** → **`connection_key`**. |
| `lnr_connection:{connection_key}:sender` | **STRING** | Строка **исходного топика** sender’а для этого логического канала. |
| `lnr_connection:{connection_key}:mess_number` | **STRING** (uint) | Последний **подтверждённый** номер сообщения для офлайн / дедупа (см. [offline-delivery-and-message-numbers.md](offline-delivery-and-message-numbers.md)). |
| `lnr_connection:{connection_key}:messages` | **LIST** (бинарные блобы) | FIFO очередь закодированных сообщений, ожидающих это соединение. Слив в стиле **`RPUSH`** / **`LPOP`**. |
| `lnr_sender:{sender_key}:listener` | **HASH** поле → значение | Поле = **`{addr}\x1f{listener_topic}`** (одно на маршрут; в старых данных — просто **addr**); значение = **`{listener_topic}\x1f{listener_name}`**. Подсказки переподключения и офлайн-маршруты этой идентичности sender’а; у пира, до которого идут несколько топиков (включая `__#internal_channel`), — поле на каждый. |

### Заметки по обслуживанию Redis

- **`clear_addresses_of_topic`** / **`clear_stored_messages`**: кратко здесь; полное **что удаляется и что нет**, политика префикса и заметка **Redis ≥ 6.2** → [operations-redis-sqlite.md](operations-redis-sqlite.md).

---

## Схема SQLite (взгляд оператора)

Один файл БД; **WAL** и **`busy_timeout`** выставляются при открытии (см. [backends.md](backends.md)). Таблицы:

| Таблица | Роль |
|---------|------|
| **`seq`** | Одна строка `id = 1`, колонка **`v`**: монотонный счётчик для новых значений **`connection_key`** (паттерн `UPDATE … RETURN` через `SELECT` после инкремента). |
| **`topic_addr`** | Строки `(topic, addr, client_name)` — те же семантики, что Redis `lnr_topic:{topic}:addr`: **`addr`** — строка bind, **`client_name`** — `unique_name`. **Первичный ключ `(topic, addr)`**. |
| **`topic_key`** | `(topic, k)` — целочисленный **ключ топика** на имя топика. |
| **`conn_key_map`** | `(composite, connection_key)`, где **`composite`** = `"{unique}:{source_topic}:{listener_name}"`. У **`connection_key`** ограничение **`UNIQUE`** (только один composite на данное целое). Ключ **`connection_key`** для нового отправителя выделяет база **слушателя** при регистрации его hello; отправитель хранит очередь под этим ключом — см. [using-sqlite.md](using-sqlite.md) (*Hello-handshake*). |
| **`conn_sender`** | `(connection_key, sender_topic)` — проволочный **`connection_key`** → топик sender’а для колбэка **`from`**. **Первичный ключ** по **`connection_key`** (один топик на ключ в этом процессе). |
| **`conn_mess_number`** | `(connection_key, v)` — последний номер ack сообщения (та же роль, что Redis `mess_number`). |
| **`sender_listener`** | `(sender_key, addr, listener_topic, client_name)`, где **`sender_key`** = `"{unique}:{source_topic}"`. **Первичный ключ `(sender_key, addr, listener_topic)`** — строка на каждый топик пира (файлы со старым ключом `(sender_key, addr)` пересобираются при открытии). То же, что Redis `lnr_sender:…:listener`. |
| **`conn_messages`** | `(id, connection_key, payload)` с **`AUTOINCREMENT id`**, индекс **`(connection_key, id)`**. Очередь закодированных блобов; **FIFO** по возрастанию **`id`**. |

### Заметки по обслуживанию SQLite

- **Область `clear_*`** и процедуры **бэкапа / WAL** → [operations-redis-sqlite.md](operations-redis-sqlite.md).

---

## Кратко «куда смотреть»

| Симптом | Redis | SQLite |
|---------|-------|--------|
| Нет адресов для топика `T` | `HGETALL lnr_topic:T:addr` | `SELECT * FROM topic_addr WHERE topic = 'T';` |
| Офлайн-очередь застряла | `LLEN lnr_connection:{id}:messages` (или API `pending_count` для этого sender’а) | `SELECT COUNT(*) FROM conn_messages WHERE connection_key = ?;` (или API `pending_count`) |
| Дедуп / курсор ack | `GET lnr_connection:{id}:mess_number` | `SELECT v FROM conn_mess_number WHERE connection_key = ?;` |
| Неверный пир / старый порт | Проверьте имена полей в `…:addr` на актуальные **опубликованные** адреса (`published_addr` / advertise) | То же в **`topic_addr.addr`** |

---

## См. также

- [offline-delivery-and-message-numbers.md](offline-delivery-and-message-numbers.md) — `connection_key`, `number_mess`, тайминг переподключения.  
- [backends.md](backends.md) — выбор Redis vs SQLite.  
- [using-the-api.md](using-the-api.md) — `refresh_address_topic`, `clear_*` только когда не running.  
- [operations-redis-sqlite.md](operations-redis-sqlite.md) — детали `clear_*`, версия Redis, бэкап SQLite.
