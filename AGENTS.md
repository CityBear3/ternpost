# リポジトリ開発ガイド

## 適用範囲と正本

このリポジトリは、自己ホスト型通知基盤のローカルプロトタイプを実装する。要件の正本は `docs/requirements/notification-system.ja.md`、設計の正本は `docs/design-doc/local-prototype.ja.md` である。このガイドは設計を再定義しない。実装前に両文書を確認し、未承認のアーキテクチャ、公開API、schema、状態遷移を追加しない。

## Workspace、crate、process

- virtual Cargo workspaceとし、first-party crateはすべて `crates/` 直下へ置く。名前には `notify-` prefixを付け、各packageを `publish = false` とする。
- crateは `notify-core`、`notify-ports`、`notify-application`、`notify-proto`、`notify-api-grpc`、`notify-adapter-scylla`、`notify-adapter-rabbitmq`、`notify-adapter-postgres`、`notify-adapter-redis`、`notify-adapter-webhook`、`notify-runtime` のみに分ける。
- 実行可能ファイルは `notify-runtime` の一つだけとし、起動modeごとに別processとして実行する。Adapter crateはlibrary境界であり、Adapterごとの別processや別binaryを作らない。
- 外部技術ごとにAdapter crateを分ける。同じ技術が複数Portを実装する場合は同じcrateに置く。例えばScyllaDBの `EventStore`、`PayloadStore`、`RetrySchedule` は `notify-adapter-scylla`、Webhookの `ChannelDelivery` と `ResultSink` は `notify-adapter-webhook` に置く。
- system clock、pass-through cipher、static API-key認証などの小さなlocal implementationは、独立Adapter crateが必要になるまで `notify-runtime` のprivate moduleに置く。

## 依存方向と公開範囲

- `notify-core` は純粋な型、不変条件、状態遷移、domain eventとそれらの具体的errorだけを所有し、他のfirst-party crateへ依存しない。
- `notify-ports` は `notify-core` に依存し、operation固有のPort contractとerrorを定義する。
- `notify-application` は `notify-core` と `notify-ports` に依存し、Use Caseを実装する。
- `notify-proto` はwire schemaとcode generationを所有する。
- `notify-api-grpc` は `notify-proto` と `notify-application` を接続する。
- `notify-adapter-*` は `notify-core` と `notify-ports` に依存し、vendor SDK、protocol、errorをcrate内へ隔離する。
- `notify-runtime` だけをcomposition rootとし、起動modeに必要なcrateを結合する。
- 新しいAdapterでもPortや他のfirst-party crateへの逆依存、依存cycleを作らない。汎用的な `common`、`shared`、`prelude` crateも作らない。
- public APIはcrate間contractに必要な最小限とし、moduleと実装詳細は原則privateにする。

## Rust toolchainと標準gate

- `rust-toolchain.toml` で stable `1.97.1` をexact指定し、profileは `minimal`、componentは `rustfmt` と `clippy` とする。nightlyを使わない。
- editionは2024、virtual workspaceのresolverは `3`、`rust-version` は `1.97.1` とする。
- dependency versionはworkspace rootへ集約し、`Cargo.lock` をcommitする。標準rustfmtを使い、Clippyのpedantic lint groupは一括適用しない。
- 実装後の標準gateは次のすべてである。

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace
```

## `unsafe`とpanicの扱い

- 全first-party crateで `unsafe_code = "forbid"` とする。依存crate内部に `unsafe` がないことまでは保証対象にしない。
- first-partyで `unsafe` が必要になった場合、局所的なallowで進めない。設計判断として再承認を得て、最小の境界、`SAFETY`不変条件、専用test、必要に応じたMiriと重点reviewを定める。
- workspaceのClippy設定では `clippy::unwrap_used` と `clippy::expect_used` をdenyし、`clippy.toml` でtest codeだけをallowする。productionで例外的に使う場合は `#[allow(..., reason = "...")]` に不変条件の根拠を書く。
- `panic!`、`unreachable!`、index accessを一括denyはしない。ただし外部入力、I/O、設定、並行処理など回復可能な失敗をpanicへ変換しない。到達可能なproduction pathに `todo!` や `unimplemented!` を残さない。

## Error設計

- first-party codeでは `anyhow`、`eyre`、安易な `Box<dyn Error>` catch-allを使わない。fallible functionまたはtrait methodの境界ごとに具体的error typeを定義し、crate全体の汎用 `Result` aliasを作らない。`thiserror` はderiveの補助に使ってよい。
- Core errorからUse Case errorへの変換はcallerが取れるactionを基準に選び、網羅的にmatchする。Domain/Core errorをまとめるcatch-all wrapperを作らない。
- Portはoperation固有errorを所有する。vendor errorをAdapter外へ公開せず、境界でPort errorへ変換する。retry可否を文字列比較やdowncastで判定せず、型または明示的なclassificationで表す。
- expected absence、通常のoutcome、suppressionなどはerrorにせず、`Option` や専用Outcome型などの通常値で表す。
- vendor errorの変換地点では、秘密情報を除いたstructured diagnosticsを残す。少なくともoperation、adapter、safe resource ID、trace ID、vendor code、retry classificationを記録する。

## Async PortとUse Case

- async Portには `async-trait` を使わず、native RPITIT（return-position `impl Trait` in trait）を使う。戻り値のFutureは `Send`、Port traitは `Send + Sync` とする。
- Use Caseは必要なPortだけをgeneric parameterとして受け取る。全Portを束ねる巨大なgeneric containerを作らない。
- runtimeで実装選択が必要ならenum adapterを使う。dynamic pluginなど具体的な要件が生じた場合に限り、composition boundaryでのtype erasureを再検討する。

## テスト

- production behaviorの変更はTDDのred、green、refactorで進め、最初に意図どおり失敗するbehavioral testを確認する。
- Unit testは対象code近傍の `#[cfg(test)]` に置き、pure rule、不変条件、状態遷移、error mappingに限定する。Port代替にはhandwritten fakeを使い、当初はmock frameworkを導入しない。
- Adapter Contract testは各 `notify-adapter-*/tests/` に置き、Testcontainersを使って実製品互換の振る舞いを検証する。
- black-box E2E testは `notify-runtime/tests/e2e/` に置き、Docker Compose構成を外部から検証する。Recovery/System testは `notify-runtime/tests/recovery/` に分離し、deterministic failpointとprocess crashを使う。test専用workspace crateは作らない。
- bugごとに無条件でregression testを追加しない。不足していたstable contractまたはinvariantを、それを所有する最下層で一度だけ証明する。
- 固定sleepを使わず、期限付きの `eventually` / `consistently` helperを使う。flakeを隠すtest retryを導入しない。
- 各testは一つのbehavioral claimと、それを直接証明する明確なassertionを持つ。定数、crate一覧、lint設定など静的定義の存在だけを確認するtestを増やさない。

## Securityとobservability

- payload、template variables、recipient endpoint、credentialをlog、metric、errorへ出さない。API key、secret header、本文、宛先も同様に扱う。
- 相関には設計文書で許可されたIDを使い、機密値の代替としてもhashや切り詰め値を安易に記録しない。
- 新しい観測項目やerror contextを追加するときは、Adapter境界を越えてvendor detailやPIIが漏れないことを確認する。
