# Спецификация сервиса ставок (Bidding Service)

| Поле | Значение |
|---|---|
| Продукт | AdScale |
| Сервис | **Bidding Service (Сервис ставок)** |
| Статус | черновик для ревью |
| Выделен из | Монолит AdScale (компонент Auction Engine) |
| Технологии | Go (транспорт, интеграции) + C++ (hot-path вычисления) |
| Протоколы | gRPC (hot path), REST (админ-плоскость), Kafka (события) |
| Связанные документы | interaction.md, api-gateway.md|

---

## 1. Контекст

В монолите AdScale компонент **Auction Engine** отвечает за взвешивание ставок и расчёт победителя аукциона. Это самый чувствительный к задержкам узел: он работает в hot path SLA ≤ 100 мс вместе с Ad Server, при этом выполняет **синхронные вызовы к PostgreSQL** и конкурирует за ресурсы БД с аналитикой, статистикой и финансами.

Цель выделения — вынести аукцион из монолита в отдельный сервис, который:

1. Перестаёт зависеть от production-БД в hot path (заменяем чтение on in-memory/Redis read model).
2. Масштабируется независимо от остального монолита.
3. Перестаёт быть точкой связности: зависимости сводятся к чётко определённым контрактам.

## 2. Границы сервиса

### 2.1 Что входит

- Получение кандидатов от Ad Server и расчёт итоговых ставок.
- Применение бизнес-правил аукциона: частотные ограничения, pacing бюджета, минимальные ставки, приоритеты.
- Определение победителя аукциона и его цены.
- Хранение и обслуживание **read model ставок** (Redis) с синхронизацией из PostgreSQL.
- Публикация событий решений аукциона (`bid.decided`) в Kafka.
- Локальный расчёт расхода бюджета (pacing) на основе событий, с периодической сверкой с Financial Service.

### 2.2 Что НЕ входит

| Компонент | Почему не входит |
|---|---|
| Подбор кандидатов, определение пользователя | Ответственность Ad Server |
| Формирование HTML/JS-разметки | Delivery Service |
| Истина по балансам и списаниям | Financial Service (bidding хранит только оценочное состояние pacing) |
| Запись кликов и показов | Statistics Service (события — через Kafka) |
| Аналитика и отчётность | Analytics Service |
| Управление ставками рекламодателем | Advertiser Dashboard (через админ-API сервиса ставок или напрямую в БД-источник) |

## 3. API

У сервиса два «окна»: быстрое и медленное.

### 3.1 Hot path — gRPC (быстрое окно)

Единственный синхронный контракт. Вызывается Ad Server'ом на каждый аукцион.

```protobuf
syntax = "proto3";
package bidding.v1;

service BiddingService {
  // Оценка партии кандидатов и расчёт победителя
  rpc Evaluate(EvaluateRequest) returns (EvaluateResponse);
  // Пакетная оценка (несколько слотов в одном запросе)
  rpc BatchEvaluate(BatchEvaluateRequest) returns (BatchEvaluateResponse);
}

message BidContext {
  string user_id = 1;            // псевдо-идентификатор пользователя
  string session_id = 2;
  string page_url = 3;
  string geo = 4;                // страна/регион
  string device = 5;             // desktop / mobile / tablet
  int32  frequency_window = 6;   // окно частотных ограничений, часы
  int32  slot_count = 7;         // число рекламных слотов
}

message Candidate {
  string ad_group_id = 1;
  string campaign_id = 2;
  int64  creative_id = 3;
  int64  base_bid_cents = 4;     // базовая ставка
  string bid_type = 5;           // CPC | CPM
}

message EvaluateRequest {
  BidContext context = 1;
  repeated Candidate candidates = 2;
  string request_id = 3;
}

message ScoredBid {
  string ad_group_id = 1;
  string campaign_id = 2;
  int64  creative_id = 3;
  int64  adjusted_bid_cents = 4; // итоговая взвешенная ставка
  int64  clear_price_cents = 5;  // цена победителя
  string reject_reason = 6;      // пусто, если кандидат прошёл
}

message EvaluateResponse {
  string request_id = 1;
  repeated ScoredBid ranked = 2; // отсортировано по убыванию ставки
  string winner_ad_group_id = 3;
}
```
**Правила:**

- Бюджет времени: 80 мс из общих 100 мс на всю цепочку показа.
- **Ретраев нет.** Если не успели или упали — Ad Server берёт запасной вариант (кеш ставки, house-ad). Повторный запрос уже не уложится в бюджет.
- Если сервис ставок вообще недоступен — цепочка не падает, а показывает house-ad

**Контрактные гарантии:** идемпотентность по `request_id` на стороне Ad Server; при недоступности сервиса Ad Server обязан применить fallback-политику

### 3.2 Admin REST API (медленное окно)

Управление ставками и правилами аукциона. Аутентификация — как у монолита, единый gateway.

| Метод | Путь | Назначение |
|---|---|---|
| `GET` | `/api/v1/ad-groups/{id}/bids` | Текущие ставки группы |
| `PUT` | `/api/v1/ad-groups/{id}/bids` | Обновить ставку/тип ставки |
| `GET` | `/api/v1/campaigns/{id}/pacing` | Состояние бюджет-пейсинга |
| `PUT` | `/api/v1/campaigns/{id}/pacing` | Изменить стратегию пейсинга |
| `GET` | `/api/v1/auction/rules` | Правила аукциона (min bid, second-price, приоритеты) |
| `POST` | `/api/v1/auction/rules` | Изменить правила (adm-only, аудит) |

Изменения валидируются, пишутся в PostgreSQL (источник истины), инвалидируют соответствующие ключи Redis и публикуют `bidding.config-updated`.

### 3.3 Асинхронные события — Kafka

Сервис постоянно «вещает в эфир» два потока событий (никто их не запрашивает — они просто идут):

| Топик | Ключ | Событие | Потребители |
|---|---|---|---|
| `bidding.bid-decisions` | `request_id` | Решение по каждому кандидату (победитель, цена, отклонения с причинами) | Statistics, Analytics, Financial (для сверки расхода) |
| `bidding.pacing-state` | `ad_group_id` | Снимок расхода бюджета (компактед) | Financial Service |
| `bidding.config-updated` | `entity_id` | Изменение ставок/правил | Внутренние подписчики, кэш-инвалидация |

## 4. Зависимости

**Сервис ставок никогда не ходит в PostgreSQL за данными во время аукциона**. В hot path нет ни одного синхронного обращения к PostgreSQL — только Redis/in-memory. Все записи асинхронные.

Как это устроено:

1. Рекламодатель меняет ставку в кабинете → изменение записывается в PostgreSQL (как обычно).
2. **Debezium** следит за журналом изменений базы и переводит каждое изменение в событие Kafka.
3. Сервис ставок читает эти события и обновляет свою «карточку памяти» (Redis).
4. Итог: изменение ставки доезжает до аукциона за 1–2 секунды — для рекламодателя это мгновенно, а аукциону не нужно ничего ждать.

Бонус: если база PostgreSQL целиком упадёт, аукцион этого даже не заметит — он работает по последней копии.

| Зависимость | Направление | Протокол | Режим | Назначение |
|---|---|---|---|---|
| Ad Server | ← Ad Server вызывает нас | gRPC | Синхронно, hot path | Оценка кандидатов |
| PostgreSQL (read replica) | чтение | JDBC/conn pool | Фоновая синхронизация | Источник истины по ставкам/таргетингу |
| Redis (read model) | чтение+запись | RESP | Hot path | Ставки, таргетинг, pacing, частотные счётчики |
| Kafka | публикация | Kafka | Асинхронно | События решений, pacing |
| Financial Service | вызов | gRPC | Фоновый, периодический | Сверка фактического расхода бюджета |
| Statistics Service | потребление | Kafka | Асинхронно | Читает `bidding.bid-decisions` |

## 5. Модель данных

Данные сервиса живут в двух местах с разными ролями:

| Хранилище | Роль | Что там лежит | Кто пишет |
|---|---|---|---|
| **PostgreSQL** | Истина (первоисточник) | Кампании, группы, ставки, правила таргетинга, состояние pacing | Campaign Service, Financial Service |
| **Redis** | Рабочая копия для аукциона | Те же ставки и правила, но в «быстром» виде + счётчики частоты показов | Сервис ставок (по событиям CDC и Kafka) |

### 5.1 PostgreSQL — источник истины (админ-плоскость)

```sql
-- Кампания: бюджет и стратегия пейсинга
CREATE TABLE campaigns (
    id                 BIGINT PRIMARY KEY,
    advertiser_id      BIGINT NOT NULL,
    name               TEXT   NOT NULL,
    status             TEXT   NOT NULL,           -- active | paused | archived
    total_budget_cents BIGINT NOT NULL,
    daily_budget_cents BIGINT NOT NULL,
    pacing_strategy    TEXT   NOT NULL DEFAULT 'even', -- even | frontloaded
    start_at           TIMESTAMPTZ,
    end_at             TIMESTAMPTZ,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Группа объявлений: единица таргетинга и ставки
CREATE TABLE ad_groups (
    id           BIGINT PRIMARY KEY,
    campaign_id  BIGINT NOT NULL REFERENCES campaigns(id),
    name         TEXT   NOT NULL,
    status       TEXT   NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Ставка группы
CREATE TABLE bids (
    id               BIGINT PRIMARY KEY,
    ad_group_id      BIGINT NOT NULL REFERENCES ad_groups(id),
    bid_type         TEXT   NOT NULL,            -- CPC | CPM
    base_bid_cents   BIGINT NOT NULL,            -- базовая ставка
    ecpm_boost       NUMERIC(6,4) NOT NULL DEFAULT 1.0, -- множитель взвешивания
    priority         INT    NOT NULL DEFAULT 0,  -- тай-брейк аукциона
    min_clear_cents  BIGINT,                     -- минимальная цена
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (ad_group_id)
);

-- Правила таргетинга группы (отрицание — оператор NOT_IN)
CREATE TABLE targeting_rules (
    id          BIGINT PRIMARY KEY,
    ad_group_id BIGINT NOT NULL REFERENCES ad_groups(id),
    dimension   TEXT   NOT NULL,   -- geo | device | audience | hour_of_day | ...
    operator    TEXT   NOT NULL,   -- IN | NOT_IN
    values      JSONB  NOT NULL,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Снимок pacing (заполняется фоновым джобом из событий + сверки с Financial)
CREATE TABLE budget_pacing_state (
    ad_group_id     BIGINT PRIMARY KEY REFERENCES ad_groups(id),
    day             DATE   NOT NULL,
    spend_cents     BIGINT NOT NULL DEFAULT 0,
    impressions     BIGINT NOT NULL DEFAULT 0,
    last_synced_at  TIMESTAMPTZ NOT NULL
);
```

Индексация: `ad_groups(campaign_id)`, `targeting_rules(ad_group_id)`, частичный индекс `bids` по активным группам. Объём данных мал (десятки–сотни тысяч строк), изменений немного — это конфигурационная плоскость, а не транзакционная.

## 5.2 Redis — hot-path read model

| Ключ | Тип | Содержимое | Инвалидация |
|---|---|---|---|
| `bid:group:{id}` | Hash | `base_bid`, `bid_type`, `ecpm_boost`, `priority`, `status` | CDC/событие `config-updated` |
| `targeting:{ad_group_id}` | Set | Допустимые значения по каждому измерению | CDC/событие |
| `budget:state:{ad_group_id}` | Hash | `remaining_cents`, `daily_budget`, `pace_factor`, `day` | Публикация из джоба сверки |
| `freq:{user_id}:{window}` | INCR + TTL | Частотные счётчики (приближённо, lossy) | TTL |
| `bids:index` | Sorted Set | Активные группы по приоритету | Полная пересборка при конфиг-событии |

Синхронизация: **Debezium CDC из PostgreSQL → консумер → Redis** (event-driven, задержка инвалидации — секунды), плюс полный rebild read model при запуске инстанса.

## 6. Лестница деградации

Правило: аукцион не должен останавливаться никогда — но должен честно «снижать качество» ступеньками, о которых видно по метрикам.

| Уровень | Когда включается | Что делает аукцион | Потери |
|---|---|---|---|
| **L0** — всё работает | Норма | Полный аукцион по свежим данным | Нет |
| **L1** — кеш ставок | Redis частично недоступен | Работает по последней известной ставке (не старше 5 минут) | pacing может чуть неточен |
| **L2** — дефолтные ставки | Redis недоступен целиком | Ставки по минимальной конфигурации из локального снапшота | нет контроля частоты и pacing |
| **L3** — house ads | Сервис ставок сам недоступен | Ad Server показывает собственную рекламу или отдаёт no-bid | аукциона нет вообще |

Важно: **вниз по лестнице — автоматически и за секунды, вверх — осторожно и с проверкой** (сначала на малой доле трафика), чтобы не скакать туда-сюда.

И непримиримое правило: **деньги от деградации не страдают**. Лучше недосчитать один показ в статистике, чем списать бюджет дважды. Сверка с Financial — фоновая, не в аукционе.

## 7. Стратегия миграции

1. **Mirror.**  Монолит работает как раньше, но копия каждого запроса уходит в новый сервис. Ответы сравниваются — копим статистику расхождений. На реальный результат новый сервис не влияет.
2. **Canary.** 1–5% реального трафика идёт в новый сервис (по весам в DSP Gateway). Монолит отвечает на остальные 95%. Откат мгновенный.
3. **Переключение.** 100% трафика в новый сервис; код аукциона в монолите остаётся на случай отката.
4. **Очистка.** Из монолита удаляется код аукциона; `bids`/`targeting_rules` остаются в общей БД до отдельного решения о выносе домена кампаний (вне скоупа этого этапа).
