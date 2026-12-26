# job-platform-shared

`JobPlatform.SharedKernel` 0.5.0, the .NET 10 library shared by the Vietnam Job Platform services: domain building blocks, Kafka event contracts and Kafka producer/consumer plumbing.

## Run

Prerequisite: `mise`.

```bash
mise trust && mise install
mise run build
mise run pack    # nupkg in ./artifacts
```

## Test

```bash
mise run test
mise run verify  # build, test, format check, pack
```

## Consume

Services restore the package from GitHub Packages, which needs a token with `read:packages` even though the package is public. Add the source once per machine and never commit the token:

```bash
dotnet nuget add source https://nuget.pkg.github.com/dut-pbl6-2026/index.json \
  --name github-dut-pbl6-2026 --username <github-username> \
  --password <token> --store-password-in-clear-text
```

## Dead-letter topic

After 5 failed attempts a message is published to `<topic>.dlq` with its original key, value and headers, then committed. The topic must exist (or be auto-created) before deploy. Configure with `Kafka__DeadLetterEnabled` (default `true`) and `Kafka__DeadLetterTopicSuffix` (default `.dlq`).

Added headers: `dlq-original-topic`, `dlq-original-partition`, `dlq-original-offset`, `dlq-exception-type`, `dlq-attempt-count`, `dlq-failed-at-utc`. Delivery is at-least-once, so readers dedupe on the three `dlq-original-*` headers.

## More

- [Release steps and contract rules](AGENTS.md)
- [Changelog](CHANGELOG.md)
- [Full stack](https://github.com/dut-pbl6-2026/job-platform-infra#readme)
- [Specification](https://github.com/dut-pbl6-2026/job-platform-docs)
