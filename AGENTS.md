# Repository Guidelines

## Project Structure & Module Organization

This repository contains only the Java SDK for RociaDB's gRPC services.

- `src/main/java/io/rociadb/sdk/` — the SDK, one package. `RociaDbBuilder`
  and `RociaDbClient` are the entry points; `RociaDbClient` holds every
  operation and the private helpers they share (`async`, `unary`,
  `boundedFanOut`). `TokenManager` and `TokenResponse` handle OAuth2,
  `RociaDbException` is the one error type, `RetryPolicy` drives
  `RociaDbClient.retry`, `DownloadStream` and the package-private `UploadCall`
  drive the two streaming RPCs, and the rest are immutable options and value
  types.
- `src/main/proto/rocia/v1/rocia.proto` — the contract, compiled at build time
  into the `rocia.v1` package (`Rocia`, `*ServiceGrpc`). Generated code lands in
  `target/` and is never edited.
- `src/test/java/io/rociadb/sdk/` — unit and integration tests, plus the
  harness: `FakeRocia` (an in-process gRPC server with an in-memory store) and
  `FakeIdp` (a mock OAuth2 provider on 127.0.0.1).
- `docs/` — the reference guides the README links to.
- `proto/CONTRACT` — the server contract version; `scripts/check-proto.sh`
  checks the `.proto` against it.

## Build, Test, and Development Commands

- `mise install` installs the pinned JDK and Maven (`mise.toml`).
- `mvn verify` generates the gRPC code, compiles with `-Xlint:all`, and runs
  every test.
- `mvn compile javadoc:javadoc` builds the API documentation; `failOnWarnings`
  makes a broken reference or a malformed comment fail it.
- `scripts/check-proto.sh` checks the `.proto` against the published contract
  (it fetches it, so it needs network access; `ROCIADB_SDKS_DIR` points it at a
  local checkout instead).

Run all three before submitting changes; `.github/workflows/ci.yml` runs them
as jobs of their own, the tests on Java 21 (the floor, `maven.compiler.release`)
and 25. Every job runs on a GitHub-hosted runner: this repository is public and
accepts forks, and the build executes repository code. Do not move CI onto a
self-hosted runner.

**Nothing beyond a JDK is needed.** `protobuf-maven-plugin` downloads `protoc`
and `protoc-gen-grpc-java` itself, and `grpc-netty-shaded` carries its own
Netty, so there is no native library to install.

## Coding Style & Naming Conventions

Java 21, four-space indentation, standard Java naming. Write all code, comments
and documentation in English only. Do not edit generated output.

### API conventions

- **Exactly one method per server operation.** Optional per-call parameters
  travel in an options or input value passed as the last argument — never in a
  sibling overload. Pagination is positional and last (`Integer limit`,
  `String cursor`, `null` meaning the default and the first page), and
  `String tenantId` is the first argument of every tenant-scoped call.
- **Every public operation returns a `CompletableFuture`** and runs its body
  through `RociaDbClient.async`, which puts it on a virtual thread inside a
  cancellable gRPC `Context`, so cancelling the future cancels its calls.
  Failures are `RociaDbException`; a `null` required argument is the only
  synchronous throw (`NullPointerException`).
- **Every option and input type is immutable**: private constructor, a
  `defaults()` or `of(..)` factory, `with*` methods returning a copy, and
  accessors returning `Optional` for what may be unset.
- **Every unary RPC goes through `RociaDbClient.unary`.** It applies the
  per-attempt deadline, refreshes the token and retries once on
  `UNAUTHENTICATED`, and maps a failed status to a `STATUS` error. Do not call
  a generated stub directly from a new method. The two streaming RPCs go
  through `UploadCall` and `DownloadStream`; both run `refreshBeforeStream`
  first, and only `uploadFile` and `openDownload` replay after
  `UNAUTHENTICATED`, through the same `refreshForReplay`.
- Keep the boundary between error kinds: `CONFIG` for a configuration mistake,
  `CONNECTION` for a dial or transport failure, `VALIDATION` for a client-side
  rule on one call's arguments, `IO` for a handle the caller handed over. The
  factories are package-private: only the SDK raises a `RociaDbException`.

### Logging policy

This is a library. It logs through `System.Logger` (`io.rociadb.sdk`): `DEBUG`
for one line per RPC with its identifying fields, and never `INFO` or `ERROR`
for routine success or failure — the caller receives the error. `WARNING` is
reserved for the seven conditions that use it: `disableAuth()`, a non-`https`
token URL, a failed background token refresh, a token response with no
`expires_in`, a token refresh that failed after `UNAUTHENTICATED`, a failed
pre-flight refresh before a streaming call, and an `uploadFileChunked` source
that failed after every declared byte had been read.

**Never log or print a secret**: no token, client secret, client id or token
URL, and no document, node, edge or file payload. Keep the `toString()` of
`RociaDbBuilder`, `RociaDbClient`, `TokenManager`, `TokenResponse`,
`NodeInput` and `EdgeInput` redacted as they are, and keep the URL out of
token-fetch error messages.

## Documentation

- **Every public type and member has a Javadoc comment**; CI builds the docs
  with `failOnWarnings`.
- Document the server's behaviour where a caller can trip over it: idempotent
  deletes, the `(from, label, to)` edge rule, what `totalCount` costs, what a
  verified download does and does not prove.
- `README.md` stays short and links into `docs/`. Its examples are mirrored in
  `ReadmeExamplesTest`, which must be updated with them; the `docs/` snippets
  are not compiled, so check every name they use against the code.

## Testing Guidelines

- Tests are JUnit 5, in `src/test/java/io/rociadb/sdk/` (the same package, so
  package-private helpers can be asserted directly). Keep them deterministic and
  loopback-only: use `FakeRocia`'s scripted failures (`fail`), delays (`delay`),
  request recorder (`calls`, `requests`) and token checking
  (`acceptedHeaders`), and `FakeIdp`'s scripted responses, rather than a mocking
  library. `FakeRocia` proves things about the client, never about the server.
- Cover success paths, invalid configuration, authentication behaviour,
  pagination, and encoding edge cases relevant to each change.

## Changelog

Every user-visible change gets an entry in `CHANGELOG.md` under the unreleased
version's `Added` / `Changed` / `Removed` / `Fixed` heading. Verify every API
name an entry mentions before committing it.

## Commit & Pull Request Guidelines

Concise, imperative commit subjects (`Add query sort support`), narrowly scoped
commits. Pull requests explain the behaviour change, motivation, validation
commands and compatibility impact.

## Releasing

1. Pick the version by the policy every RociaDB SDK follows,
   [`rociadb-sdks/VERSIONING.md`](https://github.com/RociaDB/rociadb-sdks/blob/main/VERSIONING.md):
   `MAJOR.MINOR` is a feature set defined there and must be implemented
   exactly; a `PATCH` carries fixes only. Bump `<version>` in `pom.xml`.
2. Replace `Unreleased` with the release date in `CHANGELOG.md`.
3. Run the three commands above.
4. Merge to `main`, tag the merge commit `vX.Y.Z`, push the tag, and publish
   to Maven Central.

## Protobuf

**Never edit `src/main/proto/rocia/v1/rocia.proto` here.** The server
repository is private; its contract is published, one immutable file per
release, in [`rociadb-sdks`](https://github.com/RociaDB/rociadb-sdks)
(`proto/vX.Y.Z/rocia.proto`), and this copy must stay byte-for-byte identical to
the file for the version in `proto/CONTRACT`. The file carries no
`java_package` option, which is why the generated code lives in `rocia.v1`.

To adopt a new contract: write the version in `proto/CONTRACT`, copy the
published file over `rocia.proto` without changing a byte, run the check, and
wrap whatever the contract added.

This SDK does not document other SDKs and does not compare itself to them;
that lives in `rociadb-sdks`.

## Security & Configuration

Authentication reads `AUTH_TOKEN_URL`, `AUTH_CLIENT_ID` and
`AUTH_CLIENT_SECRET`. Never commit real credentials, tokens or environment
files. Use `disableAuth()` only for controlled local or test environments.
`tenantId` is a business partition, not a security boundary — see
`docs/tenancy.md`.
