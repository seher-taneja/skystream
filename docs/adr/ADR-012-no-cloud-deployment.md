# ADR-012: no cloud deployment

Status: accepted
Date: 2027-01-01

## Context

docs/design.md planned one AWS server behind CloudFront, built with Terraform. The project has to be presentable for
at least six months. AWS's free credits for a new account (up to $200, for 6 months) would cover only part of that for a
server with the 4 GB this stack needs; the rest would cost money every month.

## Decision

SkyStream is not deployed. It runs on one computer with Docker Compose, with the same containers and memory limits a
server would use. The demo is a recording, and a live demonstration runs on the laptop.

## Alternatives

- Running on AWS for six months: a public link, but a monthly bill after the credits.
- Deploying for a few days and removing it: nearly free, and it would teach the AWS part. Still possible later; the design
  in docs/design.md stays valid for it.
- A smaller server: 2 GB does not hold Kafka, the database and a Java API together.

## Consequences

- No public link, and no claim of cloud experience from this project.
- The Terraform folder held only a version file and is removed, together with its CI job.
- Images are still built and run with their limits by the load tests, so a later deployment starts from a tested state.
