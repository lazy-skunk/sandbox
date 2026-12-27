## Docker

```
docker compose build --no-cache
docker compose up --detach
docker compose stop
docker compose down --rmi all --volumes
```

## GitHub

```
gh repo edit --delete-branch-on-merge --enable-auto-merge
gh ruleset list
gh api -X POST repos/lazy-skunk/sandbox/rulesets --input .github/protect-main.json
gh api -X PUT repos/lazy-skunk/sandbox/rulesets/28285636 --input .github/protect-main.json
```
