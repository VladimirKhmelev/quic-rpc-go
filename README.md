# quic-rpc-go

RPC для Go поверх нативных потоков QUIC ([quic-go](https://github.com/quic-go/quic-go)): один вызов — один двунаправленный поток, без HTTP. После реализации библиотеки — сравнение с gRPC в плохой сети по воспроизводимой методике.

> Проект в разработке: фазы 1–3 завершены, [итоги пилота](docs/pilot.md). API может меняться.

## Что планируется

- **Библиотека `rpc/`.** Сервисы описываются в `.proto`, клиенты и серверы генерирует плагин protoc. Четыре шаблона вызова (unary, server-stream, client-stream, bidi), статусы, дедлайны, отмена, метаданные, interceptors, keepalive, 0-RTT. Транспорты `quic` и `mem` (в памяти процесса, для тестов и замера накладных расходов).
- **Стенд.** Эмуляция плохой сети на Linux через network namespace и `tc netem`, без root: потери, задержка, джиттер, переупорядочивание, ограничение полосы.
- **Сравнение.** gRPC по HTTP/2 (одно соединение и пул), gRPC по HTTP/3, connect-go по HTTP/2. Open-loop нагрузка, p50/p95/p99 с доверительными интервалами, CPU, время установки соединения.
- **Отчёт.** Гипотезы и вердикты, графики, ограничения. Все графики строятся из сырых данных одной командой.

## Фазы

1. Основа: unary и bidi, транспорты `quic` и `mem`, стенд, генератор нагрузки, эталон gRPC/HTTP/2. **Готово.**
2. Пилот на малой матрице. **Готово:** [итоги](docs/pilot.md), [гипотезы](docs/hypotheses.md).
3. Полная библиотека и эталоны. **Готово:** реализация, локальная приёмка
   и зелёный CI принятого PR #35 (подтверждён пользователем 17 ноября 2026).
   [Таблица приёмки](docs/acceptance-phase3.md).
4. Основные эксперименты.
5. Анализ и отчёт.

## Интеграция в мессенджер

Параллельно с фазами библиотека встраивается в [messenger-on-go](https://github.com/VladimirKhmelev/messenger-on-go) — мессенджер Wisply из пяти сервисов, которые сейчас общаются по gRPC. План:

- прослойка [`grpcbridge`](grpcbridge), которая подставляет quic-rpc-go под код, сгенерированный для grpc-go (`grpc.ClientConnInterface` и `grpc.ServiceRegistrar`), чтобы сервисы работали по gRPC и по QUIC одновременно и транспорт выбирался настройкой;
- трассировка OpenTelemetry с теми же спанами, что у gRPC;
- сравнение транспортов на реальных серверах с метриками в Grafana.

Это отдельная работа: в методику сравнения из фаз 1–5 она не входит.

## Установка

Нужен Go 1.26.3 или новее. Модули версионируются отдельно, версии v0.x: API может меняться с обновлением версий.

```sh
go get github.com/VladimirKhmelev/quic-rpc-go/rpc@v0.2.0          # библиотека
go get github.com/VladimirKhmelev/quic-rpc-go/grpcbridge@v0.2.0   # код grpc-go поверх quic-rpc-go
```

Версии v0.2 говорят по протоколу версии 2 (`qrpc/2`, [описание](docs/protocol.md)) и не соединяются с клиентами и серверами v0.1: обновлять нужно обе стороны сразу.

`grpcbridge` подставляет quic-rpc-go под клиенты и серверы, сгенерированные protoc-gen-go-grpc; пример — в документации пакета.

## Генерация кода

Клиенты и серверы генерирует плагин `protoc-gen-rpcquic`. Код ложится в подпакет `<пакет>quic` (например, `chatv1quic`) с теми же именами, что у protoc-gen-go-grpc, поэтому оба генератора можно запускать на одном `.proto`.

```sh
go install github.com/VladimirKhmelev/quic-rpc-go/rpc/cmd/protoc-gen-rpcquic@latest
protoc --go_out=. --go_opt=paths=source_relative \
       --rpcquic_out=. --rpcquic_opt=paths=source_relative \
       chat/v1/chat.proto
```

Поддерживаются методы всех четырёх видов: unary, server-stream, client-stream и bidi.

## Лимиты сообщений

API ниже доступен в текущих исходниках.

По умолчанию клиент и сервер принимают сообщения до 4 МиБ; отдельного лимита
отправки нет. Лимиты относятся к сериализованному protobuf каждого сообщения:

```go
server := rpc.NewServer(rpc.MaxRecvMsgSize(9<<20), rpc.MaxSendMsgSize(9<<20))
client := rpc.NewClient(dialer, rpc.WithDefaultCallOptions(
    rpc.MaxCallRecvMsgSize(9<<20), rpc.MaxCallSendMsgSize(9<<20),
))
// A call's options override these defaults, including for streaming calls.
err := client.Invoke(ctx, method, request, response, rpc.MaxCallRecvMsgSize(16<<20))
```

`grpcbridge` поддерживает аналогичные серверные опции,
`WithDefaultCallOptions` и call options `grpc.MaxCallRecvMsgSize` /
`grpc.MaxCallSendMsgSize`. Превышение возвращает `ResourceExhausted`.
HEADERS/TRAILERS сохраняют предел 64 КиБ. Подробности — в
[протоколе](docs/protocol.md#лимиты).

Для стенда лимиты задаются явно и одинаково всем сравниваемым транспортам:

```sh
make bench-run TRANSPORT=quic LOAD=heavy-8m RUNFLAGS="-max-recv-msg-bytes 9437184 -max-send-msg-bytes 9437184"
make bench-series MATRIX=testbed/scenarios/messages-8m.yaml SERIESFLAGS=-dry-run
```

9 МиБ оставляют место для protobuf-обёртки ответа с полезными данными 8 МиБ.
`messages-8m.yaml` — короткая проверка передачи на пяти транспортах, не серия
для выводов о производительности. Лимиты сохраняются в плане и метаданных;
старые сценарии и данные пилота используют прежние значения по умолчанию.

## Передача большого объёма

Профиль `bulk` передаёт один объект 100 МиБ через server-stream: 1600 блоков
по 64 КиБ. Он работает на всех пяти транспортах с обычным лимитом сообщения
4 МиБ; весь объект не собирается в памяти. Проверяются порядок и размеры
блоков, итоговые байты и конечный статус RPC.

```sh
make bench-run TRANSPORT=quic LOAD=bulk RUNFLAGS="-warmup 0s"
make bench-series MATRIX=testbed/scenarios/bulk.yaml SERIESFLAGS=-dry-run
```

У bulk окно измерения заканчивается вместе с RPC, независимо от `-duration`.
Подключение и прогрев проходят до измерения; при ненулевом `-warmup` выполняются
последовательные полные передачи. Таймаут передачи — 60 с, меняется в YAML;
`-timeout` ограничивает подключение. Ошибка сохраняет уже полученные байты и
блоки. Анализ пишет `bulk_runs.csv` и `bulk.csv`: goodput и CPU на МиБ, отдельно
от таблиц open-loop задержек. Подробности — в
[методике](docs/methodology.md#передача-большого-объёма-q-03).

## 0-RTT при переподключении

API ниже доступен в текущих исходниках. Для использования сгенерированного кода
нужна библиотека с `SupportPackageIsVersion2`; старые сгенерированные клиенты
продолжают работать. Формат на проводе остаётся `qrpc/2`.

0-RTT включается явно на обеих сторонах:

```go
listener, err := rpcquic.Listen(addr, serverTLS, &quic.Config{Allow0RTT: true})
// Handle err, register services, then serve listener with rpc.Server.

dialer := &rpcquic.Dialer{
    Addr:       addr,
    TLSConfig:  clientTLS,
    Enable0RTT: true,
}
client := rpc.NewClient(dialer)
```

Клиент сохраняет TLS-билет в кеше на время жизни `dialer`. Можно передать свой
`clientTLS.ClientSessionCache`, чтобы разделять билеты между несколькими dialer.
Первое соединение проходит обычный handshake; ускорение возможно после получения
билета и повторного подключения к серверу, который его принимает.

Раньше завершения handshake отправляются только явно помеченные идемпотентные
вызовы. Стандартная отметка в `.proto` переносится генератором на обе стороны:

```proto
rpc GetProfile(GetProfileRequest) returns (GetProfileResponse) {
  option idempotency_level = NO_SIDE_EFFECTS;
}
```

Поддерживается и `IDEMPOTENT`. Для ручного клиента есть `rpc.Idempotent(true)`,
а для ручной регистрации сервера — поле `Idempotent` в `MethodDesc` и `StreamDesc`.
Опция `rpc.Idempotent(false)` отключает раннюю отправку отдельного вызова, включая
сгенерированный. Непомеченные вызовы ждут handshake; сервер отдельно проверяет
свою отметку до запуска обработчика и interceptors.

Ранние данные могут быть воспроизведены повторно: отметка должна учитывать весь
вызов, его метаданные, серверные interceptors и все сообщения стрима. При отказе
от 0-RTT unary автоматически повторяется один раз после handshake, а уже начатый
стрим возвращает `Unavailable` через `RecvMsg`/`Recv`. Подробности, ограничения TLS
и команда приёмочного замера — в [описании протокола](docs/protocol.md#0-rtt).
В `grpcbridge` включение ранних вызовов пока не предусмотрено.

## Стоимость RPC в памяти и замер 0-RTT

```sh
make bench-micro MICROFLAGS="--out out/micro-acceptance"
# Повторно построить таблицы из сохранённых сырых результатов:
PYTHONPATH=analysis/plots .venv/bin/python -m qrpcplots micro out/micro-acceptance
```

По умолчанию — пять отдельных запусков каждого семейства, GOMAXPROCS=1.
В памяти сравниваются `rpc-mem`, grpc-go через `bufconn`, прямой обработчик
и обработчик с protobuf-кодеком: unary и обмен внутри открытого bidi-стрима,
payload 0/100/1024/65536 Б, `ns/op`, `B/op`, `allocs/op`. Для переподключений
измеряются полный TLS, возобновление без ранних данных и 0-RTT при добавленном
RTT 0/50 мс, по 20 подключений на режим в каждом запуске.

Сборщик сохраняет исходники, версии, команды, окружение и сырые выводы;
`analysis/` содержит CSV и отчёт. Каталог должен быть новым. Можно задать
`--repeats`, `--cpu`, `--benchtime`, `--reconnect-iterations`, `--seed`.
Docker и настройка хоста не требуются. Это отдельный опыт, условия и границы —
в [методике](docs/methodology.md#стоимость-rpc-в-памяти-и-первый-ответ-q-04).

## Пул gRPC/HTTP/2

Эталон `grpc-h2-pool` использует по умолчанию четыре независимых TCP-соединения.
Новые RPC распределяются round-robin. Размер задаётся через `-pool-size N`;
bidi остаётся на выбранном соединении до завершения.

```sh
make bench-run TRANSPORT=grpc-h2-pool LOAD=small-heavy RUNFLAGS="-pool-size 4"
make bench-series MATRIX=testbed/scenarios/h2pool.yaml SERIESFLAGS=-dry-run
```

Матрица `h2pool.yaml` сравнивает N = 1/2/4/8 с одним соединением gRPC и с QUIC.
Подготовка пула идёт параллельно; в профиле переподключений `connect` означает
готовность всего нового пула. Правила сравнения описаны в
[методике](docs/methodology.md#пул-grpchttp2-gen-8).

## HTTP/3 и контроль HTTP/2

Доступны также `grpc-h3` — gRPC через connect-go по HTTP/3 — и `connect-h2`,
контрольный вариант того же обработчика и протокола gRPC по HTTP/2. Оба
используют одно соединение и полный handshake, без автоматической смены HTTP.

```sh
make bench-run TRANSPORT=grpc-h3 LOAD=bidi
make bench-run TRANSPORT=connect-h2 LOAD=small-heavy
make bench-series MATRIX=testbed/scenarios/baselines.yaml SERIESFLAGS=-dry-run
```

Connect-go и его генератор закреплены в корневом модуле. `make proto` генерирует
также `*.connect.go`; устанавливать отдельный генератор вручную не требуется.
Различия окон, лимитов и обработки некорректных вызовов описаны в
[методике](docs/methodology.md#grpc-по-http3-и-контроль-connect-gohttp2-gen-8).

## Документация

- [Протокол](docs/protocol.md): кадры, порядок кадров в вызове, коды ошибок, соответствие gRPC.
- [Стенд](docs/testbed.md): топология, профили сети, как устроены воздействия, самопроверка.
- [Методика](docs/methodology.md): выравнивание TCP и QUIC, нагрузка, окружение серий, прогон, серия, анализ.
- [Основная серия](docs/main-series.md): матрицы, покрытие гипотез, бюджет и команды воспроизведения.
- [Диагностические трассы](docs/traces.md) для разбора потерь, потоков и окон управления потоком.
- [Гипотезы](docs/hypotheses.md): гипотезы, пороги и правила вердиктов, зафиксированные до основной серии.
- [Пилот](docs/pilot.md): проверка методики на малой матрице и первые результаты.
- [Схема данных](data/schema.md): формат сырых данных прогонов и серий, таблиц анализа и пилотных данных.

## Разработка

Нужны Go 1.26 и golangci-lint 2.x, для анализа — Python 3.12. Репозиторий состоит из трёх модулей: библиотека `rpc/`, прослойка `grpcbridge/` для кода grpc-go и корневой модуль со стендом и эталонами.

```sh
make check   # gofmt, go mod tidy, сгенерированный код, go vet, линтер, тесты с -race
make fuzz    # fuzz-тесты: по 1 млн запусков на цель, сквозные цели вызовов — по 100 тыс.
make proto   # перегенерировать код из .proto (нужен protoc 3.21.12)
make testbed-shell PROFILE=interregion   # шелл внутри стенда с профилем сети
make testbed-check   # самопроверка стенда на всех профилях (нужен iperf3)
sudo make host-setup  # настроить машину для серии измерений; sudo make host-restore — вернуть
make bench-run TRANSPORT=quic PROFILE=interregion LOAD=small   # один прогон в стенде, результат в out/
make bench-pilot     # пилотная серия на настроенной машине, около 4 часов, результат в out/
make bench-series MATRIX=my.yaml SERIESFLAGS=-dry-run   # план серии по своей матрице
make bench-micro          # RPC в памяти и три режима TLS; отдельные данные в out/
make plots SERIES=out/…   # таблицы, рисунки и сводка серии в out/…/analysis
make plots-main MAIN_SERIES=out/main  # вердикты H1–H6 и графики по сырым матрицам Q-05
make bench-traces TRACE_SERIES=out/traces  # отдельные прогоны с qlog и pcap
make plots-traces TRACE_SERIES=out/traces  # события RPC и временные диаграммы
make plots ANALYSIS=data/pilot   # пересобрать данные пилота (calls.parquet — из релиза)
make plots-test           # тесты анализа
```

Тесты стенда создают network namespace без root. Ubuntu 24.04 по умолчанию это запрещает, как разрешить — в [описании стенда](docs/testbed.md#запуск). Без этого тесты стенда пропускаются.

## Лицензия

MIT, см. [LICENSE](LICENSE).
