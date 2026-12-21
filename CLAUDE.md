# SkyStream: rules for Claude Code

- docs/design.md is the design and the source of truth. Never change a design decision on
  your own. If something in it is wrong or impossible, stop and explain, with options.
- Work on one milestone task at a time. Before writing code, show a short plan and wait.
- Use the exact versions in docs/versions.md. If you are unsure whether a library option
  exists, check the official documentation and tell me what you checked.
- Every change comes with tests. Run them and show me the result before saying "done".
- Field names carry units (alt_baro_ft, gs_kt, vrate_fpm, track_deg). Never mix units.
- Kafka consumers commit offsets only after their work succeeds. All writes are idempotent.
- Never print, commit or hard-code secrets. Local secrets live in .env (git-ignored);
  .env.example lists the names with fake values.
- Python: ruff, mypy --strict, pytest. Java: Gradle, JUnit, AssertJ. Web: TypeScript strict.
- Suggest commit messages but let me commit. Never force-push, rewrite history or delete
  data, volumes or files outside this repository.
- When I say "explain", explain line by line in plain English, including why.
- At the end of each task, update docs/progress.md: done, next, open questions.
