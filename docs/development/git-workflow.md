# Git workflow

Процесс работы с ветками и историей изменений ChargingStationVehicles.

## Основные правила

1. **Одна задача — одна ветка.** Ветка создаётся от актуального `main` и живёт до полного завершения задачи.
2. **`main` всегда рабочая.** Прямые коммиты и push в `main` запрещены.
3. **История сохраняется.** Слияние выполняется только merge commit. Squash и rebase при слиянии не используются.
4. **Коммиты — атомарные.** Один коммит — одно логическое изменение. WIP-коммиты в ветке допустимы.
5. **CI — обязательное условие merge.** Красный CI блокирует слияние.

## Именование веток

| Префикс | Назначение | Пример |
|---|---|---|
| `task/` | задача из GitHub Issues | `task/24-station-publisher` |
| `fix/` | срочное исправление | `fix/ingress-429-handling` |
| `chore/` | инфраструктура, документация, зависимости | `chore/git-workflow` |

Формат: `<префикс>/<номер-задачи>-<краткий-слаг>`; для `fix` и `chore` номер не обязателен.
Слаг — строчные латинские буквы, цифры и дефисы.

## Начало задачи

```bash
git switch main
git pull --ff-only
git switch -c task/24-station-publisher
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
Scope — модуль или компонент: `contracts`, `publisher`, `ingress`, `streams`, `clickhouse`, `audit`, `ci`.

Примеры:

```text
feat(contracts): add fast_charge_count to telemetry metrics
fix(ingress): return 503 when Kafka is unavailable
test(streams): cover late events in hourly window
```

## Пуш ветки

Ветка пушится в `origin` по мере работы — это резервная копия и основа для PR:

```bash
git push -u origin task/24-station-publisher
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

4. Создать PR в `main`:

   ```bash
   gh pr create --base main --head task/24-station-publisher \
     --title "feat: station publisher" \
     --body "Closes #24"
   ```

5. Дождаться зелёного CI.
6. Слить PR **merge commit**:

   ```bash
   gh pr merge --merge --delete-branch
   ```

7. Убедиться, что issue закрыт, и обновить локальный `main`:

   ```bash
   git switch main
   git pull --ff-only
   ```

## Что запрещено

- Коммитить напрямую в `main`.
- Делать `git push --force` в `main`.
- Сливать PR с красным CI.
- Использовать squash или rebase при слиянии.
- Смешивать в одной ветке несколько несвязанных задач.
- Коммитить секреты, `.env`, локальные IDE-файлы и артефакты сборки.

## Исключения

- **Срочный fix:** ветка `fix/<слаг>` от `main`, PR, merge commit. Если fix нужен в обход очереди задач — тот же процесс, но с пометкой `priority:P0` в PR.
- **Несколько задач в одной ветке не допускаются.** Если задача разрастается, её нужно разделить на несколько issue и веток.

## Связь с GitHub

- Каждая ветка задачи ссылается на issue в PR (`Closes #<номер>`).
- Merge commit сохраняет все коммиты ветки и историю решений.
- После merge ветка удаляется, issue закрывается автоматически.
- Branch protection для `main` (PR + CI) рекомендуется включить в настройках репозитория.
