# Git workflow

Процесс работы с ветками и историей изменений ChargingStationVehicles.

## Модель веток

```text
feature/task branch ──PR──> develop ──release PR──> main
```

- **`develop`** — основная интеграционная ветка и ветка по умолчанию. Сюда сливаются
  завершённые задачи после ревью.
- **`main`** — release/production. Обновляется только из `develop` отдельным release-PR.
- **Ветка задачи** — создаётся от `develop`, живёт до завершения задачи и ревью.

Прямые коммиты и push в `develop` и `main` запрещены. Обе ветки защищены:
требуется PR и зелёный CI.

## Основные правила

1. **Одна задача — одна ветка.** Ветка создаётся от актуального `develop`.
2. **Вся работа — в ветке задачи.** Коммиты идут туда, пока задача не завершена.
3. **Merge только после ревью.** PR открывается в `develop`, CI должен быть зелёным,
   затем PR ждёт явного одобрения ревьюера. Без одобрения merge не выполняется.
4. **История сохраняется.** Слияние — только merge commit. Squash и rebase при слиянии
   отключены в настройках репозитория.
5. **`main` — только релизы.** Задачи напрямую в `main` не сливаются.
6. **PR задачи начинается с номера.** Заголовок: `[3] feat(ingress): ...`.
   Номер — порядковый номер задачи в плане 1–7. Для `chore`/`fix` — `[chore]`/`[fix]`.
7. **Ветки после merge сохраняются.** Ветка задачи остаётся в `origin` и локально;
   автоматическое удаление head-ветки при merge отключено.

## Именование веток

| Префикс | Назначение | Пример |
|---|---|---|
| `task/` | задача из плана 1–7 | `task/3-ingress-registry` |
| `fix/` | срочное исправление | `fix/ingress-429-handling` |
| `chore/` | инфраструктура, документация, зависимости | `chore/develop-workflow` |

Формат: `<префикс>/<номер-задачи>-<краткий-слаг>`. **Номер задачи — порядковый номер
в плане из 7 задач, а не ID GitHub Issue.** Для `fix` и `chore` номер не обязателен.
Слаг — строчные латинские буквы, цифры и дефисы.

| № | Задача | Ветка |
|---|---|---|
| 1 | Инициализация | `task/1-init` |
| 2 | Station Publisher | `task/2-publisher` |
| 3 | Ingress + Registry | `task/3-ingress-registry` |
| 4 | Kafka | `task/4-kafka` |
| 5 | Kafka Streams | `task/5-kafka-streams` |
| 6 | ClickHouse | `task/6-clickhouse` |
| 7 | Audit API | `task/7-audit-api` |

## Именование PR

Формат заголовка:

```text
[<номер-задачи>] <type>(<scope>): <краткое описание>
```

Примеры:

```text
[3] feat(ingress): validate telemetry and persist it to Kafka
[5] feat(streams): aggregate hourly telemetry
[chore] docs: update git workflow
[fix] fix(ingress): handle Kafka timeout
```

Номер в PR совпадает с номером задачи в плане и номером в ветке `task/<номер>-<слаг>`.

## Начало задачи

```bash
git switch develop
git pull --ff-only
git switch -c task/3-ingress-registry
```

Перед созданием ветки убедитесь, что рабочее дерево чистое.

## Коммиты

Формат сообщения — Conventional Commits:

```text
<type>(<scope>): <краткое описание>

<тело, если нужно>

Co-Authored-By: Claude Code <noreply@anthropic.com>
```

Типы: `feat`, `fix`, `refactor`, `test`, `docs`, `chore`, `perf`, `build`, `ci`.
Scope — модуль или компонент: `contracts`, `publisher`, `ingress`, `streams`, `clickhouse`,
`audit`, `ci`.

Примеры:

```text
feat(contracts): add fast_charge_count to telemetry metrics
fix(ingress): return 503 when Kafka is unavailable
test(streams): cover late events in hourly window
```

## Пуш ветки

Ветка пушится в `origin` по мере работы — это резервная копия и основа для PR:

```bash
git push -u origin task/3-ingress-registry
```

## Завершение задачи

1. Убедиться, что задача полностью выполнена и критерии приёмки закрыты.
2. Прогнать проверки:

   ```bash
   ./gradlew build
   ```

3. Запушить все коммиты:

   ```bash
   git push
   ```

4. Создать PR **в `develop`**:

   ```bash
   gh pr create --base develop --head task/3-ingress-registry \
     --title "[3] feat: ingress and registry" \
     --body "Closes #25"
   ```

5. Дождаться зелёного CI.
6. **Дождаться ревью и явного одобрения.** GitHub не позволяет владельцу репозитория
   одобрить собственный PR, поэтому формальное ревью фиксируется в чате/комментарии:
   merge выполняется только после команды ревьюера.
7. После одобрения слить PR **merge commit**:

   ```bash
   gh pr merge --merge
   ```

   Флаг `--delete-branch` не использовать: ветка задачи должна остаться.

8. Обновить локальный `develop`:

   ```bash
   git switch develop
   git pull --ff-only
   ```

   Ветка задачи остаётся в `origin` и локально.

## Релиз в main

Когда `develop` готов к релизу и есть явное указание:

```bash
gh pr create --base main --head develop \
  --title "release: <версия>" \
  --body "Release from develop"
# CI + ревью
gh pr merge --merge
```

`main` не принимает ветки задач — только `develop` через release-PR.

## Что запрещено

- Коммитить напрямую в `develop` или `main`.
- Делать `git push --force` в `develop` или `main`.
- Сливать PR с красным CI.
- Сливать PR без ревью и явного одобрения.
- Использовать squash или rebase при слиянии.
- Смешивать в одной ветке несколько несвязанных задач.
- Коммитить секреты, `.env`, локальные IDE-файлы и артефакты сборки.

## Защита веток на GitHub

Для `develop` и `main` включено:

- обязательный PR перед merge;
- обязательный статус-чек `build`;
- запрет force push и удаления ветки;
- применение правил к администраторам;
- разрешён только merge commit (squash и rebase отключены в настройках репозитория);
- автоматическое удаление head-ветки после merge отключено (`delete_branch_on_merge=false`).

Количество обязательных одобрений на GitHub — `0`, потому что автор PR и владелец
репозитория — один аккаунт. Ревью фиксируется явным одобрением пользователя в чате
перед командой merge.

## Связь с GitHub

- Каждая ветка задачи ссылается на issue в PR (`Closes #<номер>`).
- Merge commit сохраняет все коммиты ветки и историю решений.
- После merge ветка задачи остаётся в `origin` и локально, issue закрывается.
- `develop` — ветка по умолчанию; `main` — только релизы.
