# Ограниченная загрузка документов

Загрузка отделена от разбора и записи в PostgreSQL. Exporter account передаёт
байты через Unix-сокет; transfer service проверяет UID peer, права проекта
через broker, объявленный размер и SHA-256, а затем атомарно сохраняет private
manifest и файл. Worker повторно проверяет manifest и фактические байты перед
извлечением. Один source ID обозначает один логический документ в одном
project; такой же source ID или те же байты в другом project не объединяют
идентичность и права.

Broker проверяет Linux `SCM_CREDENTIALS`, полученные с каждым фрагментом
запроса через `SO_PASSCRED`; connect-time `SO_PEERCRED` не используется для
выбора полномочий. Передача уже подключённого сокета не переносит роль его
первого владельца: обработчик сверяет credentials фактического отправителя,
требует неизменность PID/UID/GID на протяжении ограниченного запроса и
отвергает переданные файловые дескрипторы. PID разбирается как знаковый
`pid_t`, UID и GID — как 32-битные беззнаковые значения.

UID и GID являются credentials процесса, но сами по себе не доказывают
принадлежность к конкретному systemd unit. Каждый обычный broker UID получает
весь обычный ограниченный набор broker-команд; считайте доверенным каждый
процесс под этим UID. Unix-socket group даёт право подключиться к сокету,
но broker отдельно проверяет UID каждого отправленного сообщения. Добавление
UID в `KIBER_ANALYST_BROKER_PEER_UID` или `KIBER_ANALYST_BROKER_CLIENT_UIDS`
даёт обычный RPC-доступ всем процессам этого UID, а не только одному unit.
Transfer identity получает только
`document-upload-authorize`. В shared-UID режиме выделенная primary group,
которую не назначают worker account или другим сервисам, снижает риск
ошибочной классификации, но не создаёт отдельную файловую идентичность.
Если Telegram-transfer и document-transfer разделяют worker UID, настройте
для каждой службы свою primary GID. Broker сверяет точную пару UID/GID из
`SCM_CREDENTIALS`: document-transfer получает только
`document-upload-authorize`, а Telegram-transfer — только `project-list` и
`source-add`. Эти GID должны быть разными, существовать в NSS и отсутствовать
в primary/supplementary группах worker account. Обычные broker-команды должны
использовать отдельный client UID. GID не доказывает принадлежность к unit:
любой процесс, который может принять этот UID/GID или передать запрос от него,
остаётся в этой доверенной границе. Ограничьте unit штатным executable и не
запускайте под worker UID shell, произвольные helper или недоверенный код.
Root и процессы с возможностью менять credentials остаются доверенными.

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
по пути `/etc/kiber-analyst/document-transfer/config.json`. Создайте для неё
отдельный root-owned каталог режима `0750`; его группа должна совпадать с
primary GID transfer-службы. Сам файл должен принадлежать `root` и этой же
группе, иметь режим `0640` или `0440`, без ссылок и дополнительных hard links.
Например, для штатных `User=kiber-importer` и `Group=kiber-importer` каталог
можно подготовить как `root:kiber-importer 0750`, а файл — как
`root:kiber-importer 0640`. В режиме worker-owned data root используйте
выделенную transfer-группу вместо `kiber-importer`. Все родительские
каталоги должны быть настоящими root-owned каталогами без права записи для
группы или остальных пользователей. Сервис при запуске проверяет эти условия
и отказывает при несовпадении GID или режима; он не исправляет права сам.

Используйте отдельные UID для exporter и importer. В `allowed_uids` укажите
только UID exporter, а `socket_gid` — выделенную группу, участником которой
является exporter.
Transfer service работает от непривилегированной учётной записи владельца
хранилища и может обратиться к broker socket. При текущем контракте приватного
data root (`0700`, владелец — эффективный UID transfer process) этот UID должен
совпадать с UID worker, который будет читать staged bytes. Для существующего
worker-owned root используйте worker UID и выделенный primary GID transfer
unit, как описано ниже. Отдельный importer UID требует отдельной проверенной
модели владения файлами; не меняйте ради него владельцев существующих данных.

Сокет находится в отдельном systemd `RuntimeDirectory`:
`/run/kiber-analyst-document-transfer`, владелец — transfer UID, режим `0711`.
Каталог не даёт посторонним создавать или удалять файлы; сам сокет имеет режим
`0660` и GID из `socket_gid`, поэтому подключиться могут только service owner
и exporter group. Transfer service также входит в группу, которой принадлежит
broker socket; `kiber-broker-client` в unit — нейтральный пример, замените его
фактической группой сокета. Эта группа даёт право Unix-подключения, а broker
отдельно проверяет credentials и разрешённый RPC. Unit больше не объявляет
`RuntimeDirectory=kiber-analyst` или
`StateDirectory=kiber-analyst`: запуск и остановка transfer service не меняют
владельца или режим существующих worker-каталогов. Отдельный runtime-каталог
может удаляться systemd после остановки сервиса.

Существующая установка может уже использовать приватный data root,
владельцем которого является worker. Не меняйте владельца или режим этой
директории ради нового transfer UID: проверки upload, quota и worker
намеренно требуют, чтобы файлы принадлежали effective UID процесса. В этом
случае transfer service может использовать worker UID с выделенным primary
GID, назначенным только root-owned systemd unit. Exporter всё равно должен
работать под отдельным UID. Создайте GID как системную группу, но не
добавляйте её в NSS-группы worker account. Укажите этот GID в `Group=` только
transfer unit; не назначайте его worker как primary или supplementary group.
Transfer UID обязан быть отдельным от всех обычных broker client UID; broker
отказывается запускаться при их пересечении, даже если задан GID. Поэтому
обычные процессы с тем же UID, но другой GID, не получают client-доступ.
Broker распознаёт запрос по точной паре per-message
`(SCM_CREDENTIALS UID, SCM_CREDENTIALS GID)`, а не по credentials процесса,
который ранее подключил переданный сокет. Transfer peer получает только
`document-upload-authorize`. Broker завершается безопасным отказом,
если для общего UID не задан выделенный GID или если эта группа уже входит
в NSS-набор worker account.

Этот режим сохраняет отдельные exporter и importer identities, но не
создаёт файловую границу между importer и другими процессами с worker UID.
Оставьте в transfer unit `ProtectHome=true` и `ProtectSystem=strict`, добавьте
системные `InaccessiblePaths=` для provider environment и других credentials
и оставьте только штатный executable. Не запускайте под этим UID shell,
произвольный helper или недоверенный код. Используйте отдельный importer UID,
когда контракт владения data root можно выполнить без изменения существующих
данных.

Обычные broker UID задаются переменными
`KIBER_ANALYST_BROKER_PEER_UID` и `KIBER_ANALYST_BROKER_CLIENT_UIDS` (список
дополнительных UID через запятую). Первая сохраняет прежний контракт и по
умолчанию равна UID broker. Каждый UID из этих значений получает обычный
broker-доступ; не добавляйте туда UID только ради transfer-сервиса. Нейтральный
пример есть в [`broker-service.example.conf`](../../config/broker-service.example.conf).
Если broker process и transfer service используют один UID, укажите
`KIBER_ANALYST_BROKER_PEER_UID` как UID действительного обычного клиента или
разведите service accounts. Оставлять default, совпадающий с transfer UID,
broker откажется: transfer identity не может одновременно иметь обычные права.

Для transfer service задайте broker service переменную
`KIBER_ANALYST_DOCUMENT_TRANSFER_UID` равной UID transfer service. Broker
разрешает этому peer ровно один RPC: `document-upload-authorize`; он сверяет
текущий project grant и существование проекта. Для предпочтительной схемы с
отдельным UID GID не задавайте. Для совместимости с существующим worker-owned
data root дополнительно задайте `KIBER_ANALYST_DOCUMENT_TRANSFER_GID` —
выделенный primary GID transfer unit. Даже в этом режиме transfer UID должен
оставаться вне `KIBER_ANALYST_BROKER_PEER_UID` и
`KIBER_ANALYST_BROKER_CLIENT_UIDS`: пересечение всегда приводит к безопасному
отказу запуска. GID должен существовать в NSS и отсутствовать среди primary и
supplementary групп worker account; не назначайте его обычным пользователям
или другим сервисам. При отдельном transfer UID worker socket, очередь, SQL и
секреты этому UID не открываются. Совместимый shared-UID режим имеет файловое
ограничение, описанное выше, и требует systemd confinement.

Если на этой же worker UID работает legacy `kiber-analyst-telegram-transfer`,
не оставляйте ему обычный broker-доступ и не назначайте document-transfer
GID. Введите для него отдельную restricted identity:
`KIBER_ANALYST_TELEGRAM_TRANSFER_UID` и
`KIBER_ANALYST_TELEGRAM_TRANSFER_GID`. Этот peer допускает только `project-list`
и `source-add`, нужные Telegram-transfer для проверки проекта и регистрации
источника. В shared-worker-root конфигурации обе restricted identity могут
использовать worker UID, но обязаны иметь разные выделенные primary GID. UID
обычного broker-клиента задайте отдельно через
`KIBER_ANALYST_BROKER_PEER_UID`; не включайте worker UID в список обычных
клиентов. Не задавайте Telegram GID, если он присутствует в NSS-группах worker
account или других сервисов.

Для shared-root режима подготовьте локальные, не отслеживаемые Git drop-ins.
В transfer unit замените placeholders на worker account, выделенную группу,
группу exporter и канонический data root; отдельный `Group=` применяется
только к transfer service:

```ini
[Service]
User=<worker-account>
Group=<dedicated-transfer-group>
SupplementaryGroups=<exporter-socket-group> <broker-socket-group>
StateDirectory=
ReadWritePaths=
ReadWritePaths=/run/kiber-analyst-document-transfer <canonical-worker-data-root>
InaccessiblePaths=<provider-environment-path> <database-credential-path> <project-policy-path>
```

В broker unit задайте UID transfer service и, только для shared-root режима,
его выделенную primary GID:

```ini
[Service]
Environment=KIBER_ANALYST_DOCUMENT_TRANSFER_UID=<worker-uid>
Environment=KIBER_ANALYST_DOCUMENT_TRANSFER_GID=<dedicated-transfer-gid>
```

Перед запуском проверьте `id -G <worker-account>`: выделенного GID в этом
списке быть не должно. Проверьте итоговые unit через
`systemd-analyze verify`; для обычной установки с отдельным importer UID
используйте поставляемые units без этого override.

После старта проверьте owner/mode `/run/kiber-analyst-document-transfer` и
режим/GID socket-файла. Не меняйте права или владельцев существующего
`/run/kiber-analyst`.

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

Если операция завершается `STORAGE_WRITE_FAILED`, для нового запроса
`job-status <request-id>` возвращает безопасное поле `error_diagnostic` с
этапом (`stage`) и символическим кодом ОС (`errno`). Чтобы получить request ID,
запустите `document-import-dry-run <upload-id>` и сохраните ID из ответа; затем
проверьте этот request через `job-status`. Диагностика не содержит пути,
имени файла, текста исключения или содержимого документа. `job-logs` содержит
только события жизненного цикла и сам по себе не заменяет этот статус. Для
запросов, завершившихся до установки этой диагностики, этап и `errno` задним
числом недоступны.

Если dry-run завершился `STORAGE_WRITE_FAILED` или `STORAGE_UNAVAILABLE`,
повторите `document-import-dry-run <upload-id>` либо вызовите
`retry <request-id>`. Broker создаёт следующую попытку в том же запросе и
с теми же проверенными параметрами staging; исходный upload и результат старой
попытки сохраняются. Повторная проверка проекта, регистрации источника и
manifest выполняется перед отправкой задания, а worker заново проверяет байты.
Пока попытка активна, повтор команды возвращает её же и не создаёт второй job.
Повтор ограничен общим лимитом попыток; `job-status <request-id>` показывает
номер попытки и доступность retry. Импорт остаётся dry-run, пока команда
`document-import` не вызвана отдельно.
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

Парсер запускает отдельный socket-activated systemd service, а не вызывает
`/usr/bin/unshare` из обычного worker-процесса. Только этот service получает
именованный AppArmor-профиль с правилом `userns,`; глобальный AppArmor sysctl
не отключается, и разрешение не выдаётся общему Python, shell или
`/usr/bin/unshare`. Worker unit получает отдельную supplementary group для
root-owned Unix `SOCK_SEQPACKET` socket. Группа должна существовать в системе,
но не должна быть primary или supplementary group учётной записи worker в NSS;
добавляйте её только директивой `SupplementaryGroups=` в worker systemd unit.
На старте sandbox проверяет это условие и завершает работу при ошибке
конфигурации. Service проверяет kernel credentials соединения (`SO_PEERCRED`),
supplementary groups подключившегося процесса (`SO_PEERGROUPS`), credentials
каждого сообщения (`SCM_CREDENTIALS` + `SCM_PIDFD`) и pidfd исходного peer
(`SO_PEERPIDFD`). Клиент ждёт фиксированный challenge после accept: сообщение
до включения per-message credentials не принимается. Для допуска должны
совпасть PID/UID/GID соединения и отправителя, supplementary groups соединения
должны содержать выделенную группу, а оба pidfd должны указывать на живой тот
же PID. Проверка группы даёт доступ процессам, запущенным с credentials worker
unit; одного совпадения UID недостаточно. Чтение `/proc/<peer>/exe`,
`/proc/<peer>/cgroup`, start time и ptrace для авторизации не используется.
`worker_executable` остаётся проверкой фиксированного runtime пути, но не
доказательством личности вызывающего процесса. AppArmor разрешает сервису
прочитать только собственный `/proc/self/attr/current` для проверки своего
label при старте; эти данные не участвуют в авторизации worker.

Ядро и архитектура должны поддерживать Linux socket ABI `SO_PASSPIDFD` и
`SO_PEERPIDFD`; startup self-test проверяет их до обслуживания запросов и
завершает service при недоступности. Pidfd привязан ядром к исходному процессу,
поэтому числовой PID сам по себе не переиспользуется для авторизации после
выхода исходного процесса. Pidfd сопоставляется с PID из соответствующей
kernel-provided credential record и проверяется на liveness через poll; чтение
`/proc/self/fdinfo` для сопоставления не требуется. Передача socket FD другому
процессу меняет sender credentials, и запрос отклоняется; также отклоняется
socket, созданный другим процессом и переданный worker. Процесс с тем же UID,
но без unit-scoped группы, не может подключиться к socket и не проходит
проверку service. Это не криптографическая идентичность отдельного бинарного
файла: root/operator, процессу которому явно назначили выделенную группу, или
коду, уже работающему внутри доверенного worker unit, доступен тот же
capability. Не запускайте в этом unit недоверенный код и не делегируйте его
управление непривилегированным процессам. Процессы с группой находятся внутри
установленной границы доверия; различить их по отдельности нельзя.
Недоверенный документ всё равно разбирается только внутри отдельного parser
sandbox.

Диагностика на целевой системе показала, что при одинаковом UID, но разных primary GID и
supplementary groups sandbox service получал `EACCES` при чтении
`/proc/<worker>/exe`; пробный доступ с эффективными UID/GID и supplementary
groups worker проходил. `kernel.yama.ptrace_scope=1` был включён, но его
изменение не потребовалось и этот параметр не установлен как причина данного
`EACCES`. Worker имел нулевые effective/permitted capabilities, `NoNewPrivs`,
активный seccomp и находился в initial user namespace. Sandbox service работал
под выделенным AppArmor-профилем `enforce` и systemd/procfs ограничениями.
Причина отказа старой проверки — credential-sensitive доступ к procfs при
различавшихся UID/GID/groups service и worker. Новая авторизация не читает
`/proc/<peer>/exe` и не требует CAP_SYS_PTRACE или правила AppArmor `ptrace`.

Регрессии проверяют kernel supplementary groups, отказ same-UID процессу без
выделенной группы, отказ при невозможности или неоднозначном чтении group
metadata, socket FD, переданный в обе стороны, выход peer и PID reuse. Целевой
systemd/AppArmor acceptance запускает same-UID outsider в отдельном transient
unit без выделенной группы: его попытка подключиться должна получить `EACCES`,
а попытка самостоятельно добавить группу через `setgroups` должна завершиться
отказом. Затем отдельный transient worker unit с этой группой выполняет
синтетический запрос. Это подтверждает unit-scoped DAC capability и
per-message identity, но не различает процессы внутри самого доверенного
worker unit.

Установите [`kiber-analyst-document-sandbox.socket`](../../deploy/systemd/kiber-analyst-document-sandbox.socket),
[`kiber-analyst-document-sandbox.service`](../../deploy/systemd/kiber-analyst-document-sandbox.service),
worker drop-in [`kiber-analyst-worker-document-sandbox.conf`](../../deploy/systemd/kiber-analyst-worker-document-sandbox.conf),
профиль [`kiber-analyst-document-sandbox`](../../deploy/apparmor/kiber-analyst-document-sandbox)
и создайте `/etc/kiber-analyst/document-sandbox.json` по
[`document-sandbox.example.json`](../../config/document-sandbox.example.json).
Файл конфигурации должен принадлежать root и иметь режим `0640` или строже;
его группа не должна включать exporter или control-channel accounts. Укажите
фактический worker UID, `worker_socket_gid` выделенной группы и cgroup самого
sandbox service. `worker_executable` и
`python_executable` должны быть `/usr/bin/python3.12`; `worker_script` должен
указывать на `document_extract_worker.py` внутри заданного `site_dir`. Loader
проверяет корневое владение и отсутствие group/world-write у родителей,
исполняемых файлов и всего import tree; символические ссылки в import tree
отклоняются. `service_uid` и `worker_uid` должны совпадать с UID worker;
извлечение от root запрещено. Data root должен быть реальным каталогом worker
с режимом `0700`. `worker_socket_gid` должен быть GID группы
`kiber-document-sandbox-client`; группа не должна входить в NSS-группы аккаунта
worker. Renderer разрешает UID через NSS и записывает имя этой учётной записи
в `User=` sandbox unit, а её primary group — в `Group=`; unit не привязан к
имени `kiber-worker`. `service_cgroup` используется только для проверки собственной
принадлежности sandbox service. Worker peer авторизуется по kernel socket
credentials, `SO_PEERGROUPS` и живым pidfd без чтения `/proc/<peer>`. Протокол
fail-closed, если group metadata, kernel credentials или pidfd недоступны либо
обрезаны.

Конфигурация старого формата с `worker_cgroup` несовместима и должна быть
заменена при установке этой версии: sandbox принимает только точную схему с
`worker_socket_gid`. Создайте локальную системную группу, не добавляйте в неё
учётную запись worker через NSS, внесите GID группы в root-owned config и
назначьте группу worker unit. До перезапуска worker проверьте, что его аккаунт
не получает эту группу при обычном login/initgroups; затем обновите config и
drop-in согласованно. Сервис отклонит старую или неполную схему, неизвестный GID
и GID, уже выданный аккаунту worker.

Скопируйте профиль в `/etc/apparmor.d/kiber-analyst-document-sandbox`, замените
только нейтральные install/data paths и загрузите его штатным AppArmor
parser. Если профиль не компилируется или systemd не может назначить его
service, не включайте service и не запускайте parser напрямую. Создайте
root-owned группу `kiber-document-sandbox-client`, добавьте её только через
drop-in к worker unit (объедините директиву с уже существующими
`SupplementaryGroups=`), перечитайте конфигурацию systemd и включите socket
unit. Socket создаётся root с режимом `0660`; service запускается только
через активированный FD 3. В service unit AppArmor label и cgroup обязаны
совпадать с root-owned config. Изменение `SupplementaryGroups=` действует
только на новые процессы: сначала дождитесь завершения/остановите приём новых
jobs и убедитесь, что worker не выполняет активную работу, затем примените
drop-in через `systemctl daemon-reload` и перезапустите worker unit. После
перезапуска проверьте supplementary GID в `/proc/<worker-pid>/status`; один
`daemon-reload` не меняет группы уже работающего процесса. В этой работе
production worker не перезапускается.

Заявка не содержит команд, путей к интерпретатору/коду, параметров запуска,
переменных окружения или списка FD. Probe принимает только `{ "mode": "probe" }`;
service сам создаёт временную цель, проверяет syscall на собственном дочернем
процессе и использует свой защищённый config как отрицательную Landlock-цель.
Для извлечения передаётся ровно один
read-only regular-file FD; service сверяет UID, inode, link count, размер,
SHA-256 и выбранный формат, а output допускается только в заранее созданном
private `document-work/<id>`. Service очищает environment перед запуском
фиксированной пары `/usr/bin/unshare` + root-owned Python/worker paths,
использует `close_fds`, отдельную process session, лимит ответа и timeout.
Ошибки возвращаются безопасным кодом без traceback и путей.

`unshare` создаёт user, PID и network namespaces. В worker-процессе обязательны
seccomp и Landlock до разбора документа: сеть, создание процессов, сигнальные
и межпроцессные операции, смена владельца/режима, метаданные и extended
attributes закрыты; filesystem доступна только для чтения кода/runtime и
входного FD, а запись разрешена только в отдельный `document-work/<id>`.
Установленные нативные parser-модули отображаются только для чтения из
root-owned immutable import tree.
Лимиты сохраняются: CPU 90 секунд, wall time 120 секунд, память 1 GiB,
открытые файлы 64, извлечённый текст и распакованный DOCX до 512 MiB. Любой
отказ создания namespace, применения seccomp/Landlock или проверки источника
возвращает `SANDBOX_UNAVAILABLE` либо конкретный безопасный код до разбора.

Service запускается без root, с `NoNewPrivileges`, пустым ambient capability
set и bounding set только из `CAP_SYS_ADMIN`. Профиль AppArmor разрешает этот
capability фиксированному launcher: он нужен внутри нового user namespace
для создания дочерних PID/network namespaces. Это не выдаёт service effective
host capability. При acceptance проверьте effective и bounding sets под
целевым UID.

Целевой Linux должен поддерживать AppArmor-профили с правилом `userns,`,
user/PID/network namespaces, seccomp и Landlock ABI 1+. На Ubuntu с
`kernel.apparmor_restrict_unprivileged_userns=1` правило действует только на
назначенный профиль service. Не меняйте этот sysctl глобально. Сверьте
`/usr/bin/unshare`, `/usr/bin/python3.12`, cgroup v2, `RestrictNamespaces`,
`ProtectSystem`, AppArmor parser и фактический label/cgroup под worker UID.
Синтетические unit-тесты не доказывают, что эти ограничения разрешены ядром,
LSM и systemd на конкретном сервере.

### Развёртывание и откат sandbox-компонента

1. Сохраните текущие worker unit/drop-in, AppArmor policy и значения sysctl;
   этот PR сам не меняет sysctl.
2. Установите пакет, root-owned JSON config, AppArmor profile и systemd units.
   Выполните `apparmor_parser --skip-kernel-load` только для проверки синтаксиса
   и `systemd-analyze verify` для обоих units. Пока не включайте socket и не
   запускайте parser на целевом сервере.
3. Перед целевым развёртыванием проверьте полную цепочку на disposable Ubuntu
   VM с установленными candidate units и runtime. Для тестов нужны `pytest`
   из `.[test]`, системный `/usr/bin/python3.12`, `apparmor_parser`, активный
   systemd как PID 1, AppArmor и `systemd-run`. Создайте тестовый root-owned
   config с GID выделенной группы `kiber-document-sandbox-client`, отдельными
   UID `kiber-worker`, группами `kiber-worker` и
   `kiber-document-sandbox-client`, остановленными sandbox units и пустыми
   тестовыми каталогами. Чтобы воспроизвести disposable acceptance из CI,
   задайте службе отдельную primary group и сохраните worker group как
   supplementary. Создайте группу и drop-in только внутри этой тестовой VM:

   ```bash
   sudo groupadd --system kiber-sandbox-service
   sudo install -d -o root -g root -m 0755 \
     /etc/systemd/system/kiber-analyst-document-sandbox.service.d
   sudo tee \
     /etc/systemd/system/kiber-analyst-document-sandbox.service.d/90-test-primary-group.conf \
     >/dev/null <<'EOF'
   [Service]
   Group=kiber-sandbox-service
   SupplementaryGroups=kiber-worker
   EOF
   sudo chown root:root \
     /etc/systemd/system/kiber-analyst-document-sandbox.service.d/90-test-primary-group.conf
   sudo chmod 0644 \
     /etc/systemd/system/kiber-analyst-document-sandbox.service.d/90-test-primary-group.conf
   sudo systemctl daemon-reload
   ```

   Эта тестовая настройка проверяет случай разных primary GID при одном UID;
   она не входит в поставляемые units и не предназначена для целевого сервера.
   Подготовьте полный wheelhouse на доверенной машине с доступом к package
   index, затем перенесите его вместе с wheel исходного проекта в защищённый
   каталог. Команда включает runtime, parser, test и build зависимости; далее
   candidate и acceptance устанавливаются только из этого wheelhouse:

   ```bash
   mkdir -p /opt/kiber-analyst/wheelhouse
   python3.12 -m pip wheel \
     --wheel-dir /opt/kiber-analyst/wheelhouse \
     '.[documents,test]' 'build>=1.2' 'setuptools>=77' wheel
   (cd /opt/kiber-analyst/wheelhouse && sha256sum ./*.whl > SHA256SUMS && sha256sum -c SHA256SUMS)
   ```

   Проверяйте manifest/hash wheelhouse при переносе и держите его недоступным
   для записи worker, importer и exporter. Wheelhouse является результатом
   resolver-а конкретного запуска; для повторяемой установки архивируйте
   wheelhouse и его `SHA256SUMS` рядом с release, сверяйте manifest перед
   установкой и используйте сохранённый wheelhouse, не пересоздавая его молча.

   Разверните candidate как обычную non-editable установку в отдельном
   versioned release. `RELEASE_ROOT` должен быть реальным каноническим
   каталогом, например `/opt/kiber-analyst/releases/main-082f6adbe9422069`;
   не используйте `current` или другую symlink в конфигурации, unit или
   AppArmor policy. Исходный checkout и release должны быть root-owned и не
   writable для group/other. Установка из checkout через обычный `pip install`
   создаёт wheel и не является editable-установкой:

   ```bash
   TARGET_COMMIT=$(git -C /opt/kiber-analyst/acceptance-source rev-parse HEAD)
   RELEASE_ROOT="/opt/kiber-analyst/releases/main-${TARGET_COMMIT}"
   sudo install -d -o root -g root -m 0755 "$RELEASE_ROOT"
   sudo /usr/bin/python3.12 -m venv "$RELEASE_ROOT/.venv"
   PACKAGE_VERSION=$(python3.12 -c 'import tomllib; print(tomllib.load(open("pyproject.toml", "rb"))["project"]["version"])')
   cd /opt/kiber-analyst/acceptance-source
   sudo "$RELEASE_ROOT/.venv/bin/python" -m pip install \
     --no-index --find-links /opt/kiber-analyst/wheelhouse \
     "kiber-analyst[documents]==${PACKAGE_VERSION}"
   sudo chown -R root:root "$RELEASE_ROOT"
   sudo chmod -R go-w "$RELEASE_ROOT"
   test "$(readlink -f "$RELEASE_ROOT")" = "$RELEASE_ROOT"
   ```

   Не добавляйте pytest и прочие тестовые инструменты в runtime release. Для
   acceptance используйте отдельное root-owned окружение из того же полного
   wheelhouse; так тестовая зависимость не попадёт в рабочий runtime:

   ```bash
   ACCEPTANCE_ROOT="/opt/kiber-analyst/acceptance-envs/main-${TARGET_COMMIT}"
   sudo install -d -o root -g root -m 0755 "$ACCEPTANCE_ROOT"
   sudo /usr/bin/python3.12 -m venv "$ACCEPTANCE_ROOT/.venv"
   sudo "$ACCEPTANCE_ROOT/.venv/bin/python" -m pip install \
     --no-index --find-links /opt/kiber-analyst/wheelhouse \
     "kiber-analyst[documents,test]==${PACKAGE_VERSION}"
   sudo chown -R root:root "$ACCEPTANCE_ROOT"
   sudo chmod -R go-w "$ACCEPTANCE_ROOT"
   ```

   Сгенерируйте согласованные config, service unit и AppArmor profile из
   поставляемых шаблонов. Renderer проверяет канонические пути и неизменяемое
   дерево release; он не выдаёт разрешение на все release-каталоги:

   ```bash
   worker_user="$(systemctl show --property=User --value kiber-analyst-worker.service)"
   test -n "$worker_user"
   sudo /usr/bin/python3.12 \
     /opt/kiber-analyst/acceptance-source/scripts/render_document_sandbox_release.py \
     --release-root "$RELEASE_ROOT" \
     --data-root /var/lib/kiber-analyst \
     --worker-uid "$(id -u "$worker_user")" \
     --worker-socket-gid "$(getent group kiber-document-sandbox-client | cut -d: -f3)" \
     --template-root /opt/kiber-analyst/acceptance-source \
     --output-dir /run/kiber-sandbox-rendered-candidate
   ```

   Установите созданные файлы только внутри disposable VM: service и socket в
   `/etc/systemd/system/`, профиль в
   `/etc/apparmor.d/kiber-analyst-document-sandbox`, config в
   `/etc/kiber-analyst/document-sandbox.json` с владельцем `root:kiber-worker`
   и режимом `0640`. В production сначала пройдите отдельный pre-upgrade
   backup и проверку отката. Затем из корня acceptance checkout выполните:

   ```bash
   sudo env KIBER_DOCUMENT_SANDBOX_DISPOSABLE=1 \
     "$ACCEPTANCE_ROOT/.venv/bin/python" -m pytest -q \
     /opt/kiber-analyst/acceptance-source/tests/test_document_sandbox_enforce.py
   ```

   Тест требует явного маркера, root, systemd PID 1 и остановленные units. Он
   проверяет, что `site_dir` находится в одном каноническом versioned release,
   путь не проходит через symlink, каталоги и импортируемые файлы принадлежат
   root и не writable для group/other. Затем он сравнивает установленный
   профиль и unit с поставляемыми шаблонами, отрендеренными ровно для этого
   release и `data_root`, и сверяет config с тем же путём. Он загружает
   профиль через `apparmor_parser --replace` и проверяет режим `enforce`.
   Затем socket activation запускает service и его startup
   self-test: тот проверяет ограничения namespace/seccomp/Landlock, выполняет
   синтетическое извлечение и публикует JSONL через hard link в runtime
   каталоге. Root-запрос должен получить `SANDBOX_CALLER_DENIED`. После этого
   тест запускает краткоживущий transient systemd worker под `worker_uid`, с
   `SupplementaryGroups=kiber-document-sandbox-client`; worker проверяет, что
   дополнительная группа действительно применена,
   сначала получает identity challenge, затем передаёт тестовый файл через
   `SCM_RIGHTS`. Отдельный transient unit с тем же UID/GID, но без socket group,
   должен получить отказ подключения; его процесс также пытается добавить
   группу через `setgroups` и проверяет ожидаемый `EPERM`.
   Проверяются полный ответ,
   текст, размер, SHA-256 и атрибуты опубликованного артефакта. Таким образом,
   тест покрывает socket activation → startup self-test → извлечение → hard-link
   публикацию → авторизованный worker request. Unit-тесты также проверяют
   передачу/inheritance socket FD и отказ после выхода исходного процесса.
   Disposable CI дополнительно задаёт sandbox-service другой primary GID при
   сохранении того же UID, чтобы проверить исправление исходного
   credential-sensitive procfs отказа;
   эта тестовая drop-in не входит в install units.
   Он останавливает только
   запущенные им transient/sandbox units и проверяет завершение sandbox PID.
   Профиль разрешает чтение `/proc/self/cgroup` для проверки собственного
   service cgroup; он не разрешает peer procfs inspection или ptrace. Сигналы
   SIGTERM/SIGKILL/SIGCONT принимаются от systemd для штатной остановки;
   остальные сигналы от unconfined peer не разрешены. Тест удаляет собственные
   синтетические файлы; загруженный профиль остаётся в disposable VM до её
   удаления или шага 5. CI запускает этот acceptance отдельной root job на
   Ubuntu 24.04; обычные unprivileged tests и syntax-only проверка не заменяют
   этот результат.
4. Только после успешного disposable acceptance на целевом сервере загрузите
   этот профиль штатным AppArmor parser. Включите выделенную group только в
   worker unit drop-in, активируйте sandbox socket и проверьте socket
   owner/group/mode и `systemctl status`/journal. При первом запросе service
   запускает фиксированный startup self-test под назначенным UID и AppArmor
   profile: проверяет user/PID/network namespaces, seccomp, Landlock, запрет
   сети и чтения `/etc/passwd` и своего config-файла, запрет собственного
   `SIGTERM` и изменения режима временного файла, затем извлекает синтетический
   TXT. Service не принимает рабочие запросы, если любой пункт не прошёл.
   При отказе запуска в systemd journal попадает только фиксированный код
   этапа; текст исключения, приватные пути и содержимое документа не пишутся.
   После этого выполните синтетический TXT dry-run через обычный worker unit.
   Это подтверждает путь под целевым worker UID, но не проверяет сигнал
   произвольному соседнему сервису отдельным действием.
5. При откате сначала остановите document imports и socket unit; дождитесь
   отсутствия активных parser children. Удалите только worker drop-in и новые
   sandbox units, перезагрузите systemd и выгрузите только профиль
   `kiber-analyst-document-sandbox`. Восстановите сохранённые unit/config
   файлы. Не удаляйте data root, staged files, worker/runtime и не ослабляйте
   AppArmor sysctl. Если новые документные операции уже созданы, сохраняйте
   их артефакты и сверяйте их отдельно перед повтором.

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
