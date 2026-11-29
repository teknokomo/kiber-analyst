# Резервирование очереди и broker

Обычная команда `kiber-analyst-backup` сохраняет согласованную пару SQLite
снимков: очередь worker и базу заявок broker. В один опубликованный manifest
также включаются подготовленные PostgreSQL dumps knowledge. Копии хранятся в
категориях `queue/`, `broker/` и `knowledge/`; для каждой категории создаётся
`SHA256SUMS`, а manifest содержит размер и SHA-256 каждого объекта.

## Настройка службы

Backup-служба должна запускаться от непривилегированного пользователя,
которому разрешено вызвать только worker backup API и читать базу broker.
Укажите те же каталог данных и runtime socket, которые использует worker:

```ini
Environment=XDG_RUNTIME_DIR=/run
Environment=KIBER_ANALYST_DATA_ROOT=/path/to/kiber-analyst-data
Environment=KIBER_ANALYST_BACKUP_ROOT=/path/to/kiber-analyst-data/backups
Environment=KIBER_ANALYST_BROKER_DATABASE=/path/to/kiber-analyst-data/broker/requests.sqlite3
Environment=KIBER_ANALYST_BACKUP_DESTINATION=remote:private/kiber-analyst
Environment=RCLONE_CONFIG=/path/to/protected/rclone.conf
```

Пути должны соответствовать фактическим настройкам worker и broker. Например,
`XDG_RUNTIME_DIR=/run` нужен, когда их control socket расположен в
`/run/kiber-analyst/`; если socket использует другой каталог, передавайте
одинаковое значение обоим компонентам. Файл rclone config содержит секреты:
ограничьте чтение пользователем backup-службы и не помещайте его в Git.

## Снимок и проверки

Команда вызывает worker для SQLite Backup API очереди, затем снимает базу
broker тем же SQLite API. До публикации она проверяет `integrity_check`,
foreign keys и то, что каждая ссылка broker `attempts.job_id`,
`embed_renewals.previous_job_id` и `lifecycle_meta.parent_job_id` существует
в снимке очереди. Если чтение не удалось, схема несовместима или ссылка
отсутствует, manifest не публикуется. Проверьте причину и повторите запуск;
не чините SQLite вручную и не публикуйте половину пары.

После переноса копий в отдельный scratch-каталог можно выполнить read-only
проверку:

```bash
kiber-analyst-backup --verify-pair /scratch/queue.sqlite3 /scratch/requests.sqlite3
```

Ожидаемый ответ содержит `status: verified`, число jobs и число уникальных
ссылок broker на jobs. Команда не изменяет входные базы.

Для настоящей проверки восстановления восстановите обе копии SQLite Backup
API в отдельные файлы scratch, затем запустите `--verify-pair` на этих
файлах. Сначала проверьте SHA-256 из опубликованного manifest и
`SHA256SUMS`. Не восстанавливайте одну базу поверх рабочей, пока вторая
остаётся на более новом состоянии: при откате worker и broker восстанавливают
как пару и вручную сверяют jobs, заявки и внешние результаты.

Обычный backup не останавливает worker или broker. Если параллельная запись
создала несогласованный снимок, проверка ссылок завершится отказом без
публикации; повторите backup после завершения текущей операции. Для
maintenance snapshot перед обновлением используйте runbook
[`queue-v4-upgrade-rollback.md`](queue-v4-upgrade-rollback.md), который
предписывает остановить broker, проверить очередь и снять согласованную пару.
