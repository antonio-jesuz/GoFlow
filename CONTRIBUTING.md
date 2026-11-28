# Contributing to GoFlow

Thanks for your interest! Contributions of all sizes are welcome.

## Development setup

```bash
go mod tidy
docker compose up -d postgres redis rabbitmq   # infrastructure only
cp .env.example .env && set -a && . ./.env && set +a
make run-api       # terminal 1
make run-worker    # terminal 2
```

## Before opening a pull request

```bash
make fmt vet lint test
```

- Add or update **tests** (Testify) for any behaviour change.
- Keep the dependency rule: `domain` and `service` must not import pgx, go-redis, amqp or chi.
- New job types must be **idempotent** and respect `ctx` cancellation.
- Update the README / `docs/` when behaviour, configuration or the API changes.
- Use [Conventional Commits](https://www.conventionalcommits.org/) (`feat:`, `fix:`, `docs:`, `test:`, `chore:`).

## Reporting bugs

Open an issue with the GoFlow version/commit, how you ran it, expected vs actual behaviour and relevant logs (they are structured JSON with a `request_id` or `job_id`).
