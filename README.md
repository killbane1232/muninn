# Muninn — HTTP/WebRTC и Reticulum

`main` сохраняет HTTP/WebRTC по умолчанию и добавляет нативный Go Reticulum.
Для RNS задайте `MUNINN_TRANSPORT=rns`; существующие HTTP-развёртывания, mesh,
PostgreSQL и обычный `docker compose up --build` сохраняют прежнее поведение.
Python-прототип заменён; он остаётся в истории Git. Далее описан RNS-режим;
HTTP-настройки: [README.webrtc.md](README.webrtc.md).

## Сборка и запуск

Нужен Go 1.27.4 или новее.

```sh
make build
mkdir -p var/rns
cp examples/rns/server.conf var/rns/config
MUNINN_TRANSPORT=rns MUNINN_RNS_CONFIG=var/rns/config MUNINN_STORE_DSN=var/muninn.db ./dist/muninn-rns
```

Процесс выводит постоянный адрес `rns://<32 hex>`. Передайте его клиентам.
TCP-порт примера — 4242; транспорт RNS можно настроить в обычном RNS config.
`MUNINN_RNS_CONFIG` указывает **файл**, не директорию. Приватный ключ Muninn
сохраняется рядом как `muninn.identity`; сохраняйте всю директорию состояния.
Без config создаётся изолированный узел без интерфейсов, не публичный listener.

По умолчанию используется SQLite. Существующие переменные
`MUNINN_STORE_DRIVER=postgres` и `MUNINN_STORE_DSN` сохраняются.
HTTP — режим по умолчанию; его также можно явно выбрать через `MUNINN_TRANSPORT=http`.

```sh
docker compose -f docker-compose.rns.yml up --build
```

RNS Compose использует `Dockerfile.rns` и монтирует пример TCP config и постоянный volume `/data`.

## Архитектура

Нативный стек `git.quad4.io/reticulum/Reticulum-Go` закреплён в `go.mod` на
`v1.6.2-0.20261127101334-de8050d9c42b`, с локальным исправлением двойного
TCP reader в `third_party/reticulum-go` (см. `HUGINN.md`). Он встроен в Go-процесс; `rnsd`, Python,
LXMF и sidecar не требуются. Это экспериментальная реализация Reticulum:
проверяйте совместимость с конкретной сетью и интерфейсами перед эксплуатацией.

Сеть использует RNS identity, announce, path discovery, authenticated Links и
request/response Resources. Сервисы: `muninn.api.v1` и `huginn.peer.v1`.
В RNS-режиме нет HTTP-сокета, WebSocket, ICE/STUN/TURN или WebRTC-трафика.
`net/http` остаётся внутренним интерфейсом для существующих обработчиков Muninn.
В одном процессе поддерживается один RNS core (реестры стека глобальные).
RPC ограничен 4 MiB и таймаутом 30 секунд; для очень медленных каналов потребуется
адаптация таймаутов и объёма запросов каталога.

Собственная доставка — существующий протокол Huginn: E2E-конверты, подписи,
зашифрованные чанки, durable outbox, хранение у других клиентов и подтверждение
после записи в SQLite. Muninn хранит каталог и метаданные размещения чанков.
Для получения при выключенном отправителе нужен доступный storage peer, на
котором ранее подтверждено размещение. RNS ACK постановки в обработку сам по
себе не означает сохранение сообщения.

Старый HTTP mesh Muninn в RNS-режиме отключён. RNS transport nodes маршрутизируют
пакеты; автоматическая репликация каталогов нескольких Muninn пока не реализована.
У всех участников этого варианта должен быть общий каталог Muninn. Python mailbox
и формат БД предыдущего прототипа не используются и не мигрируются.

## Проверка

```sh
go test ./...
RNS_INTEGRATION=1 go test -timeout 3m ./internal/rnsnet
```

Сетевой тест запускает отдельные Go-процессы на loopback: RPC 128 KiB, обратный
вызов, повторное использование Link и сохранение identity. Для полной проверки
обоих репозиториев после `make build`:

```sh
go run ./scripts/rns-lab \
  --muninn /absolute/path/to/muninn/dist/muninn-rns \
  --core /absolute/path/to/huginn-messenger/dist/huginn-core
```

Лаборатория создаёт три RNS transport node в цепочке и три клиента, проверяет
каталог, сообщения, файл 128 KiB, offline с выключенным отправителем и перезапуск.
Логи и `report.json` сохраняются в напечатанной временной директории.

## Независимые релизы

Ветка `reticulum`, версия в `RNS_VERSION`, теги только `rns-v*`.
`main`, его `VERSION`, теги `v*` и workflow независимы. CI проверяет Go-тесты и
нативный RPC, собирает Linux amd64/arm64 архивы с SHA256SUMS. Huginn дополнительно
включает shared library и C header. GitHub Release помечен prerelease и
`latest=false`. Контейнеры: `ghcr.io/<owner>/<repository>-rns:edge` и `:rns-v0.2.0`.

После изменения `RNS_VERSION` и коммита:

```sh
git push -u origin reticulum
git tag rns-v0.2.0
git push origin rns-v0.2.0
```

CI требует, чтобы commit тега принадлежал `origin/reticulum`, а версия совпадала.
Внешние secrets не нужны: Actions использует `contents: write` для release и
`packages: write` для GHCR. Сам этот checkout ничего не публикует.

Старые инструкции: [README.webrtc.md](README.webrtc.md). Стандартный workflow `.github/workflows/build.yml` работает на `main`;
отдельный `.github/workflows/reticulum.yml` сохраняет RNS prerelease-канал.

## Подписки RNS на новые сообщения

RNS-клиенты вызывают `POST /api/v1/inbox/watch` через аутентифицированный
`/muninn/v1` RPC. Обычный HTTP-доступ к операции отклоняется. Первая подписка
содержит `recipients: [{key, proof}]`: proof — Base64 Ed25519-подпись строки
`huginn/inbox/v1\n<RNS peer ID>\n<recipient key>` ключом получателя/группы.
Последующие запросы содержат только `cursor`. Watch также продлевает регистрацию
пира на 120 секунд; подписка истекает через 3 минуты без запросов.

Ответ содержит `cursor` и `changed`. Клиент подтверждает курсор после сверки
перечисленных получателей. Старое подтверждение не очищает изменения, поступившие
одновременно с обработкой ответа. После перезапуска/истечения подписки сервер
возвращает 409; после потери регистрации — 428. Клиент должен повторно подписаться
или зарегистрироваться и сверить сохранённые сообщения.

Успешная запись метаданных чанков помечает получателя изменившимся. Сервер объединяет
серии записей в небольшой `muninn/inbox/v1` пакет по существующему RNS Link;
соединение для push не создаётся. Потерянный пакет восстанавливается следующим
watch. Подписки личных чатов и групп проверяются по подписи и ограничены по размеру
и количеству. Сервер можно обновить раньше клиентов: прежние API сохранены.
