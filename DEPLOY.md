# Deploying

One small Linux server running Docker. Postgres, the scheduler and two workers all run
there, so queries stay local. Nothing needs an open inbound port besides SSH.

## First start

```bash
git clone https://github.com/TJA0308/Internship-pipeline-engine.git
cd Internship-pipeline-engine
( umask 077; echo "POSTGRES_PASSWORD=$(openssl rand -hex 16)" > .env )
nano .env        # optional: add the alert settings from .env.example
docker compose -f compose.prod.yaml up -d --build
```

Keep the password to letters and digits: it goes into a connection URL. It is only applied
when the database volume is first created.

## Check it is working

```bash
docker compose -f compose.prod.yaml ps -a      # migrate: Exited (0); the rest: Up
docker compose -f compose.prod.yaml logs --tail 50 scheduler worker
docker compose -f compose.prod.yaml exec db psql -U pipeline -d pipeline \
  -c "SELECT kind, status, count(*) FROM jobs GROUP BY 1, 2 ORDER BY 1, 2"
```

## Update

```bash
git pull && docker compose -f compose.prod.yaml up -d --build
```

## Back up and restore

Nightly dump, keeping two weeks. Add with `crontab -e`, adjusting the path:

```cron
0 4 * * * cd $HOME/Internship-pipeline-engine && mkdir -p backups && docker compose -f compose.prod.yaml exec -T db pg_dump -U pipeline -Fc pipeline > backups/$(date +\%F).dump && find backups -name '*.dump' -mtime +14 -delete
```

Restore into an empty database (this replaces what is there):

```bash
docker compose -f compose.prod.yaml stop scheduler worker
docker compose -f compose.prod.yaml exec -T db pg_restore -U pipeline -d pipeline --clean --if-exists < backups/YYYY-MM-DD.dump
docker compose -f compose.prod.yaml start scheduler worker
```

These backups sit on the same server. Copy them elsewhere now and then.

`docker compose down -v` deletes the database volume. Leave off `-v`.
