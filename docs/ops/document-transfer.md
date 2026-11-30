# Ограниченная загрузка документов

Загрузка отделена от разбора и записи в PostgreSQL. Exporter account передаёт
байты через Unix-сокет; transfer service проверяет UID peer, права проекта
через broker, объявленный размер и SHA-256, а затем атомарно сохраняет private
manifest и файл. Worker повторно проверяет manifest и фактические байты перед
извлечением. Один source ID обозначает один логический документ в одном
project; такой же source ID или те же байты в другом project не объединяют
идентичность и права.

## Установка

Установите продукт с extra для форматов, которые нужны оператору:

```bash
python -m pip install 'kiber-analyst[db,documents]'
kiber-analyst-document-transferd --help
kiber-analyst --help
```

`kiber-analyst-document-control` — это SSH forced-command endpoint, а не
интерактивная CLI-команда; его единственный запрос описан ниже.

Передайте сервису root-owned конфигурацию, основанную на
[`document-transfer-service.example.json`](../../config/document-transfer-service.example.json),
владельца `root`, режим `0640` или строже. Используйте отдельные UID для
exporter и importer. В `allowed_uids` укажите только UID exporter, а
`socket_gid` — выделенную группу, участником которой является exporter.
Transfer service работает от непривилегированного importer UID, который
владеет `data_root` и может обратиться к broker socket. `data_root` должен
совпадать с worker data root, иметь режим `0700` и находиться на том же
хранилище, где worker будет читать staged bytes.

Для transfer service задайте broker service переменную
`KIBER_ANALYST_DOCUMENT_TRANSFER_UID` равной UID transfer service. Broker
разрешает этому UID ровно один RPC: `document-upload-authorize`; он сверяет
текущий project grant и существование проекта. Другие broker operations,
worker socket, очередь, SQL и секреты этому UID не открываются.

Установите
[`kiber-analyst-document-transfer.service`](../../deploy/systemd/kiber-analyst-document-transfer.service)
после замены нейтральных service-account и installation path на значения
конкретной системы. Создайте exporter-side
`~/.config/kiber-analyst/document-transfer-client.json` из
[`document-transfer-client.example.json`](../../config/document-transfer-client.example.json),
владельца exporter UID, режим `0600`. Файл содержит только путь сокета.

В `authorized_keys` привяжите ключ exporter к точной команде:

```text
restrict,command="/opt/kiber-analyst/.venv/bin/kiber-analyst-document-control" ssh-ed25519 <public-key> <comment>
```

Не добавляйте shell, PTY, forwarding, sudo или доступ к broker/worker socket
для exporter account. Доступ к сокету даётся только через выделенную группу.

## Загрузить файл

Операция `document-control` принимает только одну команду и читает байты из
stdin. Отправляйте явный проект и новый либо существующий document source ID;
максимум — `4,000,000,000` байт на файл. Передача вычисляет SHA-256 по тем
байтам, которые реально пришли из stdin. Пример для авторизованного SSH-ключа:

```bash
size=$(stat -c '%s' ./handbook.pdf)
sha=$(sha256sum ./handbook.pdf | cut -d' ' -f1)
ssh -T document-export@host \
  "upload research document:handbook Handbook pdf $size $sha" \
  < ./handbook.pdf
```

Успешный ответ содержит только `upload_id`, размер, SHA-256 и признак
повторного использования staged-пакета. Upload ID — непрозрачная ссылка на
завершённую staged-загрузку, а не одноразовый токен или право доступа: broker
при dry-run/import заново проверяет текущие права проекта и точное совпадение
source, project и manifest. Одинаковая завершённая загрузка идемпотентно
возвращает тот же upload ID; конкурентные одинаковые загрузки сходятся к одной
staged-копии. Если соединение оборвалось до публикации manifest, незавершённый
файл удаляется; повтор начинает передачу с нулевого байта, сохраняя уже
завершённые uploads.

## Извлечь, загрузить и индексировать

Передайте upload ID в существующий ограниченный broker/control канал:

```text
document-import-dry-run <upload-id>
document-import <upload-id>
document-embed <source-id> <project> [version] [extraction-version]
source-status <source-id> <project>
```

`document-import-dry-run` выполняет извлечение и транзакционный путь записи с
подтверждённым rollback. После проверки используйте `document-import` для
обычной загрузки. Повтор с теми же байтами и параметрами идемпотентен; новые
байты добавляют immutable version, а изменившийся extractor создаёт
отдельную extraction revision. Оригинал, прежний текст и цитаты не заменяются.
Embeddings — отдельный производный слой.

Поиск CLI:

```bash
kiber-analyst search 'search terms' --project research --source document \
  --source-id document:handbook --document-status undetermined
kiber-analyst search 'historical terms' --project research --source document \
  --source-id document:handbook --document-version 1
```

MCP bearer token сопоставляется с principal через root-owned digest mapping;
дальше каждый search, get-document и citation обращается к PostgreSQL и
проверяет роль этого principal в целевом project. Наличие валидного bearer
token само по себе не предоставляет доступ к чужому project. По умолчанию
поиск охватывает текущую extraction независимо от статуса; фильтры статуса и
версии явные. `undetermined` и `proposal` остаются видимыми в рамках project.
Этот канал не утверждает документы: статус `approved` остаётся отдельным
решением уполномоченного человека.

Поддерживаемые форматы: TXT, Markdown, PDF и DOCX. OCR для сканов и
обработчики иных форматов пока не включены. Проверка с Telegram session,
провайдером и реальным пользовательским документом не нужна для unit/CI и не
выполняется этими синтетическими тестами.

Staged uploads сохраняются для идемпотентного повтора и аудита. Автоматическое
удаление staged-оригиналов намеренно отсутствует: удаление возможно только
после отдельной политики хранения, которая свяжет исходный объект с
сохранённой document version и исключит активные/повторяемые заявки.

## Изоляция извлечения и квота

Извлекатель запускается отдельным дочерним процессом от того же
непривилегированного service account, что и worker. Запуск от root запрещён.
На Linux процесс запускается через systemный `/usr/bin/unshare` в отдельных
user, PID и network namespaces. Затем обязательны seccomp и Landlock: сеть,
создание процессов, сигнальные и межпроцессные операции, смена владельца и
режима файлов, изменение временных меток и extended attributes закрыты;
файловая система доступна только для чтения кода/runtime и оригинала через
переданный открытый дескриптор, а запись разрешена только в отдельный
`document-work/<id>`. Процесс остаётся непривилегированным вне user namespace.
Если любой namespace или syscall filter не устанавливается, операция
завершается `SANDBOX_UNAVAILABLE` до разбора документа.

Требования к целевому Linux-хосту: `/usr/bin/unshare` от root, обычный файл без
прав записи для группы/остальных; ядро с user, PID и network namespaces,
seccomp и Landlock ABI 1 или новее; запуск user namespace должен быть разрешён
для service account. Проверьте `user.max_user_namespaces > 0` и, если ядро
предоставляет этот переключатель, `kernel.unprivileged_userns_clone=1`.
Ограничения контейнера, systemd `RestrictNamespaces`, LSM и локальной политики
не должны блокировать требуемые user/PID/network namespaces или Landlock.
Поддержка этих возможностей и выполнение sandbox acceptance-теста должны быть
проверены от фактического worker UID на целевом сервере; локальный CI этого не
подтверждает.

Лимиты извлечения: входной файл не больше выбранного лимита до 4 000 000 000
байт, CPU дочернего процесса — 90 секунд, общее время — 120 секунд, память —
1 GiB, число открытых файлов — 64, распакованный DOCX — не более 512 MiB,
извлечённый текст — не более 512 MiB. Превышение отражается отдельным
безопасным кодом. Поддерживаемые PDF/DOCX-парсеры не исполняют вложенные
макросы, ссылки или код. Конкретную поддержку seccomp/Landlock и фактические
лимиты необходимо подтвердить на целевом ядре при установке.

Квота общая для transfer и worker и резервируется под межпроцессной блокировкой;
ожидание блокировки ограничено 10 секундами, после чего операция возвращает
`DOCUMENT_STORAGE_QUOTA_UNAVAILABLE` и её можно безопасно повторить.
До создания временной директории импорт резервирует верхнюю границу извлечения
и временную копию оригинала; отдельно резервируется постоянная копия. В
расчёт входят `document-uploads`, `document-store` и незарезервированные
остатки `document-work`; активный workspace исключается из повторного учёта,
но его фактический размер сверяется с резервом. Параллельные импорты учитывают
резервы друг друга. Если места не хватает, импорт возвращает
`DOCUMENT_STORAGE_QUOTA_EXCEEDED`; исходный staged-файл и сохранённые версии
остаются на месте. После аварийного завершения lease учитывается до следующей
операции квоты; она сверяет PID и его start-time и очищает только приватный
`document-work/<id>`, указанный в проверенной записи резерва. Каталоги без
подтверждённой записи не удаляются автоматически и продолжают занимать квоту.

Повторная загрузка байтов исторической версии A после B явно реактивирует A:
импорт возвращает `status=reactivated`, переключает текущую версию на A и
переиспользует её неизменяемый оригинал и extraction. `document-import-dry-run`
ничего не переключает и сообщает `would_reactivate=true`. Новые версии и
прежние embeddings не удаляются. Для embeddings исторической версии используйте
необязательные аргументы `version` и `extraction-version` у `document-embed`;
обычный поиск ранжирует только векторы текущей версии, а исторический поиск
требует явного фильтра версии.
