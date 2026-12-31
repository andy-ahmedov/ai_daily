# Neuro Hooligan через GitHub Actions

Это отдельная сборка приватного индекса проекта. Основной бот, PostgreSQL, рассылка,
Yandex AI и расписание рижского дайджеста в ней не участвуют. VPS и включённый дома
компьютер для ежедневной работы не нужны. Один раз настройте доступ на своём компьютере.
Ключи и коды в чат, Git, Issues или Google Drive не отправляйте.

## 1. Проверьте права и папку

- Используйте только источники и способы обработки, на которые у вас есть права.
  [Условия Telegram](https://telegram.org/tos/content-licensing) и
  [пункт 1.5 условий API](https://core.telegram.org/api/terms) ограничивают сбор и
  использование данных с ИИ. Публичность канала сама по себе такого разрешения не даёт.
  До подтверждения прав оставьте расписание выключенным.
- Выберите в Telegram папку с явно добавленными каналами, например AI. Отключите
  категорию «Все каналы». В режиме `folder` вы подтверждаете обработку подходящих
  публичных каналов этой папки, включая будущие добавления. Добавляйте только разрешённые
  источники. Мастер привязывает выбор к имени и ID папки. При её замене или переименовании
  повторите настройку. Для режима `fixed` и старых установок действует прежний список ID.
  В обоих режимах группы, закрытые каналы и материалы с защитой пропускаются.
  Причины пропусков и названия видны локально. Нужен хотя бы один подходящий канал.
- Возьмите api_id и api_hash своего приложения на [my.telegram.org/apps](https://my.telegram.org/apps).
  BotFather не требуется. Будет создана новая пользовательская сессия Telethon.
  Рекомендуется отдельный аккаунт без личной переписки. Авторизация даёт доступ ко всему
  аккаунту, ограничение папкой реализовано кодом. Кто может менять master, может изменить
  код, который получит секреты. Проверьте доступы к репозиторию и изменения перед слиянием.

## 2. Создайте OAuth-клиент Google

1. Для одного аккаунта откройте [Personal mode](https://console.cloud.google.com/auth/overview/personal)
   и выберите Desktop app. Сохраните JSON вне репозитория. При авторизации используйте
   тот же аккаунт, чей Drive подключён к ChatGPT. Готовый Personal-клиент можно использовать снова.
2. В проекте этого клиента включите [Google Drive API](https://console.cloud.google.com/apis/library/drive.googleapis.com).
   Подтвердите оба разрешения мастера, `drive.file` и `drive.appdata`. Они нужны для файла
   индекса и скрытого состояния. Полный доступ к Диску не нужен.
3. Для существующего клиента External в Testing учитывайте [истечение токена через 7 дней](https://developers.google.com/identity/protocols/oauth2#expiration).
   [Personal](https://support.google.com/cloud/answer/15549945) требует отдельного проекта
   и работает без Publish app.

## 3. Запустите мастер у себя

Установите Git, [GitHub CLI](https://cli.github.com/) и Python 3.12. Запустите PowerShell.
Если репозиторий уже есть, перейдите в него и выполните `git switch master` и
`git pull --ff-only origin master` вместо клонирования. Не запускайте мастер из чужой ветки.

```powershell
gh auth login --hostname github.com --web
gh repo clone andy-ahmedov/ai_daily
cd ai_daily
py -3.12 -m venv .neuro-venv
.\.neuro-venv\Scripts\python.exe -m pip install --require-hashes -r requirements-neuro.txt
.\.neuro-venv\Scripts\python.exe -m pip install google-auth-oauthlib==1.6.0
.\.neuro-venv\Scripts\python.exe setup_neuro.py
```

В Linux вместо последних четырёх команд выполните в каталоге проекта:

```bash
python3.12 -m venv .neuro-venv
.neuro-venv/bin/python -m pip install --require-hashes -r requirements-neuro.txt
.neuro-venv/bin/python -m pip install google-auth-oauthlib==1.6.0
.neuro-venv/bin/python setup_neuro.py
```

Мастер проверит права администратора GitHub, создаст окружение neuro-hooligan и ограничит
его веткой master. Если окружение уже существует с другими правилами, мастер остановится.
В Settings → Environments → neuro-hooligan → Deployment branches and tags выберите
Selected branches and tags, добавьте только Branch master. Для автоматических запусков
проверьте, что нет обязательного ручного согласования каждого запуска.

1. Введите yes и путь к скачанному JSON, подтвердите вход в Google в браузере.
   Будут созданы приватная папка NeuroHooligan, пустой neuro-hooligan.json и скрытый
   neuro-cursor.json. Не добавляйте общий доступ. Не создавайте одноимённые файлы вручную.
2. Укажите имя папки Telegram, api_id, api_hash, телефон с кодом страны, код из Telegram
   и пароль 2FA, если запрошен. В Windows Terminal ввод маскируется звёздочками.
   Проверьте список, введите `folder` или `fixed` и подтвердите передачу сессии словом `yes`.
3. Мастер передаёт значения через стандартный ввод gh secret set. В GitHub Environment
   появятся TG_API_ID, TG_API_HASH, TG_SESSION, TG_FOLDER, TG_APPROVED, DRIVE_CLIENT_ID,
   DRIVE_CLIENT_SECRET, DRIVE_REFRESH_TOKEN, DRIVE_REPORT, DRIVE_CURSOR. Не копируйте их вручную.
   При прерванной записи отзовите новую сессию в Telegram → Устройства и повторите мастер.

4. Для автоматической проверки ответьте `yes` на последний вопрос. Мастер запустит
   `publish` в master и покажет URL запуска. Оставьте окно открытым. Только после успешной
   проверки доставки мастер включит NEURO_ENABLED и прочитает значение обратно. Если GitHub
   не вернул статус или запуск не прошёл, проверьте Actions. После сохранения секретов
   повторять авторизацию для ручного запуска не нужно.

## 4. Ручная проверка и включение расписания (если не выбрали автоматическую)

1. Откройте [Actions → Neuro Hooligan](https://github.com/andy-ahmedov/ai_daily/actions/workflows/neuro-hooligan.yml).
   Если Actions отключены, разрешите их в Settings → Actions → General. Используются
   только официальные actions/checkout и actions/setup-python, закреплённые по SHA.
2. Run workflow → master → check. Дождитесь зелёного шага Validate and deploy private index.
   Например, для 40 подходящих и 10 защищённых в режиме folder ожидается
   `ok=40/40`, `errors=0 excluded=10 missing=0`. Режим check не меняет файлы.
   В режиме folder число ожидаемых равно total минус excluded. Ошибки входят в знаменатель.
   В режиме fixed ожидается весь подтверждённый список, в том числе отсутствующие ID.
   При ограничении Telegram дождитесь указанного времени перед следующим запуском.
3. Run workflow → master → publish. Команда разворачивает индекс только в вашем Drive.
   Дождитесь `Verified report and checkpoint`. Проверьте в Drive файл
   `NeuroHooligan/neuro-hooligan.json`, поля schema, checked_msk, coverage.
   Через подключённый Диск проверьте, что файл читается в ChatGPT. Публичная ссылка не нужна.
4. Включите расписание переменной **репозитория** (не секрет и не переменная окружения):

```bash
gh variable set NEURO_ENABLED --body true -R andy-ahmedov/ai_daily
```

Альтернатива — [Settings → Secrets and variables → Actions → Variables](https://github.com/andy-ahmedov/ai_daily/settings/variables/actions)
→ New repository variable → NEURO_ENABLED со значением true.
Остановка — та же команда со значением false. Ручной запуск останется доступен.

## Что проверять при сбоях

- Основная сборка в 09:30 МСК, резерв в 09:48. Резерв читает состояние и пропускает
  Telegram после полной утренней доставки. GitHub [может задержать или пропустить запуск](https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows#schedule).
  Для публичных репозиториев после 60 дней без активности проверьте, включено ли расписание.
- В открытых логах видны время, счётчики и этапы. Push в master по файлам сборки запускает
  только автономные тесты. Зелёный test сам по себе не подтверждает доставку.
- Индекс содержит ссылки, даты, отметки о медиа и статус каналов. Текст, сами медиа и
  ключи в него не включаются. Внешние ссылки могут содержать приватные параметры.
  Один файл обновляется по ID, Google Drive может сохранять историю версий.
  Не подключайте к нему одновременно локальную выгрузку rclone.
- Код 2 означает неполный охват или паузу Telegram. Частичный отчёт может быть доставлен.
  Успешные границы сдвигаются после проверки содержимого. Повтор за тот же день
  сохраняет исходную границу, ухудшенный повтор не вытесняет успешные каналы.
  При FloodWait сбор прекращается, следующая попытка учитывает паузу.
- Код 1 означает ошибку настройки или доставки. Проверьте этап в Actions, доступ
  к файлам, права OAuth и активность сессии. Не публикуйте секреты для диагностики.
  Если ключи утекли, выключите расписание, отзовите сеанс Telegram и доступ Google
  в [аккаунте](https://myaccount.google.com/connections), удалите секреты окружения.
  Перед повторной настройкой убедитесь, что прошлый процесс завершился.
- [Описание локального режима и структуры отчёта](neuro-hooligan.md).
