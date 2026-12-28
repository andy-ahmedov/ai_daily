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
- В Telegram выберите отдельную папку (например, AI), явно укажите в ней 32 открытых
  канала. Выключите автоматическую категорию «Все каналы». Проверьте имена при настройке.
  Сборщик сопоставляет папку с подтверждёнными ID, не вступает в каналы, игнорирует
  новые ID и пропускает защищённые материалы. Если ID изменились, повторите настройку.
- Возьмите api_id и api_hash своего приложения на [my.telegram.org/apps](https://my.telegram.org/apps).
  BotFather не требуется. Будет создана новая пользовательская сессия Telethon.
  Рекомендуется отдельный аккаунт без личной переписки. Авторизация даёт доступ ко всему
  аккаунту, ограничение папкой реализовано кодом. Кто может менять master, может изменить
  код, который получит секреты. Проверьте доступы к репозиторию и изменения перед слиянием.

## 2. Создайте OAuth-клиент Google

1. В [Google Cloud](https://console.cloud.google.com/projectcreate) создайте отдельный проект.
   Выберите его и включите [Google Drive API](https://console.cloud.google.com/apis/library/drive.googleapis.com).
2. В [Google Auth Platform](https://console.cloud.google.com/auth/overview) нажмите Get started.
   Назовите приложение Neuro Hooligan, укажите свои адреса поддержки и контакта.
   Для личного Gmail выберите External. В Audience при Testing добавьте себя в Test users.
3. В Data Access укажите только права
   `https://www.googleapis.com/auth/drive.file` и `https://www.googleapis.com/auth/drive.appdata`.
   [Первое](https://developers.google.com/workspace/drive/api/guides/api-specific-auth)
   относится к файлам приложения, [второе](https://developers.google.com/workspace/drive/api/guides/appdata)
   нужно для скрытых контрольных точек. Полный доступ к Диску не требуется.
4. Для постоянной работы переведите свой OAuth-проект в Production через Audience →
   Publish app **до авторизации**. Это статус OAuth-приложения, файлы остаются приватными.
   Для внешнего приложения в Testing [refresh token действует 7 дней](https://developers.google.com/identity/protocols/oauth2#expiration).
   После перехода из Testing повторно авторизуйте мастер, если токен уже был выпущен.
5. [Clients](https://console.cloud.google.com/auth/clients) → Create client → Desktop app.
   Скачайте JSON в личную папку вне репозитория. При входе выберите тот Google-аккаунт,
   чей Drive подключён к ChatGPT. Сервисный аккаунт и rclone не нужны.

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
   и пароль 2FA, если запрошен. Ввод секретов скрыт. Проверьте список каналов до второго yes.
3. Мастер передаёт значения через стандартный ввод gh secret set. В GitHub Environment
   появятся TG_API_ID, TG_API_HASH, TG_SESSION, TG_FOLDER, TG_APPROVED, DRIVE_CLIENT_ID,
   DRIVE_CLIENT_SECRET, DRIVE_REFRESH_TOKEN, DRIVE_REPORT, DRIVE_CURSOR. Не копируйте их вручную.
   При прерванной записи отзовите новую сессию в Telegram → Устройства и повторите мастер.

## 4. Проверьте доставку и включите расписание

1. Откройте [Actions → Neuro Hooligan](https://github.com/andy-ahmedov/ai_daily/actions/workflows/neuro-hooligan.yml).
   Если Actions отключены, разрешите их в Settings → Actions → General. Используются
   только официальные actions/checkout и actions/setup-python, закреплённые по SHA.
2. Run workflow → master → check. Дождитесь зелёного шага Validate and deploy private index.
   Ожидается `ok=32/32`, `errors=0 excluded=0 missing=0`. Этот режим не меняет файлы.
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
