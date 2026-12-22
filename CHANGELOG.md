# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/).

## Unreleased

### Breaking Changes

* **`WAIT` now blocks when the requested replica count is unreachable.** Previously a node whose
  role was `standalone` answered `WAIT <n> <timeout>` with `0` immediately, and a node in cluster
  mode answered `0` unconditionally. Both shortcuts are gone: `WAIT` counts the replicas attached to
  the node that received it and blocks until the count is reached or the timeout expires, in every
  mode. This is Redis/Valkey parity — a replica may be mid-attach, so an unreachable count is a
  reason to wait, not to give up. Clients that used `WAIT 1 5000` as a cheap no-op on a
  replica-less node will now block for the full timeout; pass `timeout` values you are willing to
  wait for.
* **`WAIT` can now return an error.** A `WAIT` parked across a demotion is released with
  `-UNBLOCKED force unblock from blocking operation, instance state changed (master -> replica?)`
  instead of an acknowledgment count (Redis's `disconnectAllBlockedClients` behavior).

### Features

* Cluster-mode data replication is served by the same PSYNC plane as standalone replication, and a
  Raft-driven promotion or demotion now reaches the data path — a promoted cluster node accepts
  writes and serves `PSYNC` to its own replicas. `CLUSTER SHARDS` reports the real data-plane
  replication offset instead of the Raft last-applied index.

## [0.2.0](https://github.com/frogdb/frogdb/compare/v0.1.0...v0.2.0) (2026-12-22)


### ⚠ BREAKING CHANGES

* **memory:** fail boot on a refused shard arena bind; move real-thread arena tests out

### Features

* **cluster:** make the promotion staleness bound live, and document selection ([8251e3c](https://github.com/frogdb/frogdb/commit/8251e3c9ab5f781b6c031c796d17326b35def242))
* **cluster:** rank offset-unknown candidates last and filter departing replicas under handoff ([d3fbac7](https://github.com/frogdb/frogdb/commit/d3fbac7047e4e5d7a4071e012eb277aefe308205))
* **cluster:** refuse stale reads on a quorum-fenced node ([b48f16f](https://github.com/frogdb/frogdb/commit/b48f16fdd55cd69dbee91f574a94c5ea5baf4004))
* **cluster:** SPUBLISH refuses a slot the cluster cannot place ([e2baab0](https://github.com/frogdb/frogdb/commit/e2baab0ceb17932ba627f4d33d9f2cd2204aefa6))
* **commands:** align noscript and stale flags with upstream ([d228abe](https://github.com/frogdb/frogdb/commit/d228abef8f87d7bd3157f3c0c4606222ae982cc5))
* **commands:** full key specs, argument docs and audited tips in COMMAND INFO/DOCS ([7c19b16](https://github.com/frogdb/frogdb/commit/7c19b16b19f1657718975eaebbcc2b8b6c0f10fa))
* **commands:** gate OOM write rejection on a DENYOOM flag ([aabc663](https://github.com/frogdb/frogdb/commit/aabc6632d14a0a1a3b836540c2ceed096c5cf941))
* **commands:** nested subcommand entries in COMMAND INFO/DOCS ([ba7aa08](https://github.com/frogdb/frogdb/commit/ba7aa08b99af825ba154dd328e536660650204c9))
* **commands:** per-subcommand key specs, arity and flags for container commands ([69e23dd](https://github.com/frogdb/frogdb/commit/69e23ddd09a0b5860f5d6960c7b6cd805793712c))
* **commands:** subcommand admission overrides — HELP served stale, CLUSTER RESET noscript via flag ([d74f86c](https://github.com/frogdb/frogdb/commit/d74f86c25da014ac7f5e037a397dee2936daac42))
* **commands:** vendor upstream acl_categories alongside command metadata ([b35cdd5](https://github.com/frogdb/frogdb/commit/b35cdd57382e251eb3577e999e5a479303f6dbb3))
* **commands:** vendor upstream command metadata and cross-check it against our specs ([02e776b](https://github.com/frogdb/frogdb/commit/02e776b38bed56a30bde575ea7fd63b29877d28b))
* **commands:** vendor upstream key specs, arguments, history and tips ([386a67d](https://github.com/frogdb/frogdb/commit/386a67de0c4a9c3722e78bbbbc4b2b04359bb6fb))
* **commands:** vendor upstream subcommand rows for container commands ([7721463](https://github.com/frogdb/frogdb/commit/77214635a806421e9ff0836bd229e8dd8c0bb56c))
* **compat:** bump Redis compatibility target to 8.6.1 ([019fb0f](https://github.com/frogdb/frogdb/commit/019fb0fd0122de0d81884c490985110a6872cf05))
* **compat:** redis-feel wave 1 — real introspection, truthful shims, 8.6.0, cmd-full ship paths ([2f71b94](https://github.com/frogdb/frogdb/commit/2f71b949dabc053b5a3248ff8e8ba4d119d6f7b2))
* **compat:** redis-feel wave 2 — COMMAND DOCS from compile-enforced per-command docs (issue 03) ([81103ae](https://github.com/frogdb/frogdb/commit/81103aebae8c56fc8bd8f87891bc4d52defdfb9e))
* **config:** colocation is a deployment decision, not an executor one ([00f1589](https://github.com/frogdb/frogdb/commit/00f1589d22d82d33d6a2cea948e7382b038fef82))
* **config:** expose client-output-buffer-limit as a startup-fixed param ([e8fe6cd](https://github.com/frogdb/frogdb/commit/e8fe6cdacc5638aa4300f0c61482541a294e55ab))
* **core:** admit a script's writes at the shard write seam ([e3e7c81](https://github.com/frogdb/frogdb/commit/e3e7c81a6d2b06e2883dbe1937c72eaba9a7c580))
* **core:** count cold nominations on the eviction candidate metric ([d4d8f86](https://github.com/frogdb/frogdb/commit/d4d8f865f323d9581f7c5951722f8156d6eaf896))
* **core:** drive eviction from the keyspace's cold ordering when it has one ([83c4ffc](https://github.com/frogdb/frogdb/commit/83c4ffc7210a5f44dfebc7c77ddacfedca767fca))
* **core:** enforce the noscript admission gate ([785fd51](https://github.com/frogdb/frogdb/commit/785fd51a65fe2a08c4bdb9bad996732940538b6f))
* **core:** per-shard coverage watermark Y_s and the full-sync drain ack ([3c19405](https://github.com/frogdb/frogdb/commit/3c194053dd2aaeef85518bff31d6d19b050cb81c))
* **core:** put the keyspace behind a seam, with the table as a backend ([7383ce4](https://github.com/frogdb/frogdb/commit/7383ce40f6f2b00f1bcdd3bc697c92b205ba2595))
* **memarch:** [#21](https://github.com/frogdb/frogdb/issues/21) transaction buffering budget and hard cap ([98599d0](https://github.com/frogdb/frogdb/commit/98599d0d2f49e31b1c2d08edba13d6433813af46))
* **memory:** fail boot on a refused shard arena bind; move real-thread arena tests out ([d5e5749](https://github.com/frogdb/frogdb/commit/d5e5749c2b44f5e1f79606f09ec3f922f1a7f03d))
* **memory:** per-core broker, the Budget handle, and the arena-sample seam ([08d90f9](https://github.com/frogdb/frogdb/commit/08d90f9ba96a03a6fbb8f34a2488eb319468f875))
* **memory:** per-shard arena stats, narenas:1, and a sampled exporter ([e3a8154](https://github.com/frogdb/frogdb/commit/e3a8154ff7214a1b85507b24201a5ecd3fa768fb))
* **memory:** pin the intended arena count and regenerate derived docs ([cbc2f45](https://github.com/frogdb/frogdb/commit/cbc2f45db30b3c7fc2357f94104a2940dcf0a5c0))
* **memory:** wire each shard's jemalloc arena reading into its broker ([9a8c85b](https://github.com/frogdb/frogdb/commit/9a8c85b2bad71ff2bdf67fc9651d0a50fa947dbc))
* **memory:** wire the tracking table to a Budget and add the buffer-growth gate ([1ecd0c3](https://github.com/frogdb/frogdb/commit/1ecd0c382117af056625f4266d8956273f9adfce))
* **metrics:** export RocksDB's own memory counters ([c0c332d](https://github.com/frogdb/frogdb/commit/c0c332d750c6807712ff07f6fd70fd18339ee688))
* **net:** bind a jemalloc arena per shard thread ([eaa1793](https://github.com/frogdb/frogdb/commit/eaa1793b6f6f9e04df73c323e7e3e23ef76d7eaf))
* **net:** introduce the ShardExecutor placement seam (memory-architecture issue 01) ([6f0fad7](https://github.com/frogdb/frogdb/commit/6f0fad7c9836473d0123714558ede32010af9bfc))
* **net:** per-core NetworkOutput budget beside the per-core buffer pool ([b7e5262](https://github.com/frogdb/frogdb/commit/b7e5262341eb5742ac0ede3d085f192ee90062e6))
* **net:** per-core size-classed network buffer pool ([b012272](https://github.com/frogdb/frogdb/commit/b012272d34c67e066dc6997cfafaaa0452e41e8e))
* **persistence:** FlushHold — pin the WAL flush engine across a full-sync cut ([6e26ca0](https://github.com/frogdb/frogdb/commit/6e26ca0bad7a5f9c6a981cb72e2080c2257a9015))
* **persistence:** move staging and backup inside the data directory (spec-gaps 21) ([05601b0](https://github.com/frogdb/frogdb/commit/05601b0553db7a699d2a36e4c082fdc10d75a9bc))
* **persistence:** name backups from a persisted monotone counter (spec-gaps 27) ([6768863](https://github.com/frogdb/frogdb/commit/676886318d16ac3d04df16261bb7c11ed117b735))
* **persistence:** one process-wide block cache and write-buffer manager ([4f7a339](https://github.com/frogdb/frogdb/commit/4f7a339970a46a0a5382a84438a8f46a549f3ee8))
* **persistence:** verify a staged checkpoint before installing it (spec-gaps 04) ([6a08636](https://github.com/frogdb/frogdb/commit/6a0863687f9d44f486469eccc1732f534ae879f4))
* **protocol:** zero-copy parse path — args are refcounted slices of the pooled read buffer ([bb6f8a5](https://github.com/frogdb/frogdb/commit/bb6f8a50ea4f407d98c74d87695be389aa061f95))
* **quint:** fail quint-run on a witness observed in 0 traces ([b31b383](https://github.com/frogdb/frogdb/commit/b31b383f81a9046e7cd50b42805712956c83788f))
* **replication:** carry the per-shard coverage vector from the drain to the trailer ([84fd115](https://github.com/frogdb/frogdb/commit/84fd1154879c24d536636dc24f4fa0c774316cb5))
* **replication:** charge the replica feed to NetworkOutput and enforce the replica class ([0d45a89](https://github.com/frogdb/frogdb/commit/0d45a897d9e9aeab18803153e6f57bdd50c7c90c))
* **replication:** count aborted full syncs in INFO as full_sync_hold_breaches ([ece576c](https://github.com/frogdb/frogdb/commit/ece576ce3937a2f19694448fecdee6a701601c1d))
* **replication:** ignore frames at or below the replica's applied head ([a05e5f6](https://github.com/frogdb/frogdb/commit/a05e5f661cd4900f6c6ba76dd3e8f5571df04b3f))
* **replication:** per-shard coverage vector in the full-sync trailer ([41becd8](https://github.com/frogdb/frogdb/commit/41becd88a0692de11e1bcc6461c5e2287083156c))
* **replication:** per-shard skip floors on the replica ([e0be6a9](https://github.com/frogdb/frogdb/commit/e0be6a9048a4a4d39ba671c776fd562a9db440fd))
* **replication:** persist the coverage vector with the offset it qualifies ([a318b9d](https://github.com/frogdb/frogdb/commit/a318b9de6a4d8576791460d6a1937d1ee992af07))
* **replication:** refuse window grants over an unaccounted tail ([3f0ffdc](https://github.com/frogdb/frogdb/commit/3f0ffdc90f092944704427dad9e6a0055e1a99f4))
* **server:** add an INFO arenas section for per-shard arena depth ([fc94ac2](https://github.com/frogdb/frogdb/commit/fc94ac23d50e3f7830230e3f5651bc504400a94e))
* **server:** add DEBUG ARENA-DECAY to retune arena decay at runtime ([caf2bc8](https://github.com/frogdb/frogdb/commit/caf2bc8366926c2cff928e2e07f3af7c68cd5b15))
* **server:** finish fragmentation polish — ops docs, metrics reference, gate pins ([241ab0d](https://github.com/frogdb/frogdb/commit/241ab0d83cdf5b7c5d7ec2de2835a21f6a19d7ae))
* **server:** implement DEBUG OBJECT with truthful-fields reply ([76df081](https://github.com/frogdb/frogdb/commit/76df081d7b55dcf7d12c1b6e12af8c45136ba812)), closes [#19](https://github.com/frogdb/frogdb/issues/19)
* **server:** move the output-buffer account into the replica feed ([1af1ea6](https://github.com/frogdb/frogdb/commit/1af1ea698290383e443e76283d0fc37964b0768a))
* **server:** one client-output-buffer-limit enforcement seam ([2c47f3d](https://github.com/frogdb/frogdb/commit/2c47f3d44b8fde1e29188aa7a0d7fcf5dde73822))
* **server:** parse Redis's client-output-buffer-limit spelling ([82b8f4d](https://github.com/frogdb/frogdb/commit/82b8f4d3a499552fe01dc2793dbb97d9f7ee5026))
* **server:** pin connections to the core that owns their shard ([4817d32](https://github.com/frogdb/frogdb/commit/4817d32033486aba020f6098be4eba1aaf652f51))
* **server:** refuse stale reads on a link-down replica by default ([df4c2f4](https://github.com/frogdb/frogdb/commit/df4c2f4f43011ac4ce4e4aa939d2b40edef98f7a))
* **server:** set jemalloc decay explicitly in malloc_conf ([615b7b6](https://github.com/frogdb/frogdb/commit/615b7b6592a71f64806698f46e0ab85ed7485da0))
* **server:** wire the frame path to the output-buffer seam ([fe96d44](https://github.com/frogdb/frogdb/commit/fe96d448ada6453817f58c1b74918a8eb8163900))
* **table:** cache a fruitless victim walk in the store backend ([674a38a](https://github.com/frogdb/frogdb/commit/674a38a0c8c4a442ded296c0715c7062ff7cafdf))
* **table:** directory, incremental split, split-stable SCAN cursor ([ed1dda2](https://github.com/frogdb/frogdb/commit/ed1dda2e0a47987e0efd0298ac8745e76a0caad4))
* **table:** segment geometry, tagged words, COW records, keyed hasher ([0612ab9](https://github.com/frogdb/frogdb/commit/0612ab94aaec934d5e68beceb5f1543926fcda62))
* **table:** segment-granularity 2Q queues in the segment header ([03ca4c1](https://github.com/frogdb/frogdb/commit/03ca4c104bc600116be9c4c6435c5a188e8bc576))
* **table:** Table::cold_candidates, the 2Q victim walk ([76825db](https://github.com/frogdb/frogdb/commit/76825dbe93a30205ed81da131a6701225ac21257))
* **telemetry:** budget the arena sampler and export per-arena depth ([d0d063b](https://github.com/frogdb/frogdb/commit/d0d063b139ddf1d2a0a8acf561486c41aa62150d))
* **telemetry:** per-shard arena registry sampled on a fixed tick ([c7aa315](https://github.com/frogdb/frogdb/commit/c7aa3150d3a430cdd3584e3e7de5f19b2eb40d17))
* **telemetry:** per-shard jemalloc arena mallctls behind the one caller ([1ed0641](https://github.com/frogdb/frogdb/commit/1ed064109c0a60002abe30575164ee26a63007be))
* **telemetry:** read per-arena depth and decay from mallctl ([1e3f34c](https://github.com/frogdb/frogdb/commit/1e3f34c67ef45076d5e3066c2b214050dd512018))
* **txn:** carry off-target watch generations into the EXEC commit ([112251b](https://github.com/frogdb/frogdb/commit/112251b1e4c1a9217702955c5f901d80b6611e9b))
* **types:** block-packed large forms for hash and set ([3e7fe83](https://github.com/frogdb/frogdb/commit/3e7fe83b627a579cf1e763aa54a13ad71501b577))
* **types:** move zset member bytes into per-value blocks; retire BTree score index ([ff63368](https://github.com/frogdb/frogdb/commit/ff633682b45e54fb42fa6289a344f48fb079abd7))
* **types:** quicklist chain of listpack blocks for lists ([2cd246b](https://github.com/frogdb/frogdb/commit/2cd246b6fa0e07cfb313533efb673c6965e45aa3))
* **types:** store stream entries in packed listpack segments ([04e908e](https://github.com/frogdb/frogdb/commit/04e908e5da74a0a9586dd0a32627654b9f224e30))
* **vll:** wound-wait, revocation and AMBIGUOUS gather for the continuation lock ([f33806f](https://github.com/frogdb/frogdb/commit/f33806f063401a0dda7ca9ee33689601ce5dce0d))


### Bug Fixes

* **acl:** fill command category table from vendored upstream data with parity gate ([d477636](https://github.com/frogdb/frogdb/commit/d47763684a3dee36fa754594ab52654e53813ed0))
* **bench:** add flush_hold_handle to WalConfig initializers in persistence bench ([b0be259](https://github.com/frogdb/frogdb/commit/b0be2598a485dab7891c4c7fbab0cf92d6eb631b))
* **blocking:** deny-blocking context replies op-aware nil, not scalar ([cb81d19](https://github.com/frogdb/frogdb/commit/cb81d19dfb5b3908b4aaa488b86261e58488a8a1))
* **blocking:** drain plain XREAD waiters when their key turns wrong-typed ([8f70949](https://github.com/frogdb/frogdb/commit/8f70949ad25a033d1dc5a9a93e0e23993cfe2b3d))
* **blocking:** order the slot-migration drain by registration ordinal ([d5eda74](https://github.com/frogdb/frogdb/commit/d5eda74b9acd6e78d1456d499065cf66689762dc))
* **blocking:** re-park a waiter the waking write has nothing to give it ([d0f7975](https://github.com/frogdb/frogdb/commit/d0f797504a5f2360b08e68c7169679ea6a04e45d))
* **blocking:** refuse the immediate pop under a node-global CLIENT PAUSE ([62f6fc1](https://github.com/frogdb/frogdb/commit/62f6fc103aa80c54b7485763a14048ac4802a482))
* **blocking:** stop signaling by dropping the wake token; row the topology cases ([8822e82](https://github.com/frogdb/frogdb/commit/8822e82e7a8a98f83f0d35f3c656411e1ace3c29))
* **blocking:** supervise a parked wait so it can see EOF and CLIENT KILL ([f73ab95](https://github.com/frogdb/frogdb/commit/f73ab95f5989527648b5c88e740dcf215772258a))
* **build:** stop quint-verify-model reporting a proven invariant as a failure ([59d2cab](https://github.com/frogdb/frogdb/commit/59d2cabc1e075b0c0774996ec788f3cd3425835e))
* **cluster:** observe the inbound link weakly from the cluster bus ([6568159](https://github.com/frogdb/frogdb/commit/6568159bf2a08c9eb0dd76d561d2f57c3fd9f1c9))
* **commands:** route SUNSUBSCRIBE through shard-channel slot check ([d2dd04b](https://github.com/frogdb/frogdb/commit/d2dd04b449b6ef13b5a9571539df249d953514fa))
* **compat:** clear the two clippy test lints left by wave 1 ([d835904](https://github.com/frogdb/frogdb/commit/d835904cffa7b0ab41668690af9086e3ffb70aeb))
* **compat:** redis-feel wave 3 — LATENCY RESET integer reply; close issues 01-10, file 12 ([68f2fc6](https://github.com/frogdb/frogdb/commit/68f2fc66d736da11cc626d7e36c93b48a295055b))
* **connection:** drive output accounting from a housekeeping tick, one pubsub knob ([e67002d](https://github.com/frogdb/frogdb/commit/e67002d6f77a0e3a8c9de522ef21b0e0fc0445f7))
* **core:** allow the extra argument on execute_transaction ([a502e69](https://github.com/frogdb/frogdb/commit/a502e69b1de2d2858c249e42e69c89297ed02281))
* **core:** gate the test-only Entry constructor on the backend that uses it ([ba41752](https://github.com/frogdb/frogdb/commit/ba41752642974e4d6e76d3fd7704292ae9b638a1))
* **core:** never cache a victim walk that was never made ([338d16a](https://github.com/frogdb/frogdb/commit/338d16acf75df62191541daa2d107a9cd9692901))
* **core:** recognize the import target while the source still owns the slot ([28ba5ef](https://github.com/frogdb/frogdb/commit/28ba5ef2b51a2bd1b6258b786e0459eae91ee91d))
* **core:** settle the turmoil-feature clippy debts in the shard handlers ([bc62f3a](https://github.com/frogdb/frogdb/commit/bc62f3a713eeecf643e39f7971a209b6f098c8c2))
* **dev:** drop foreign Justfile hunks accidentally swept into d2955c82 ([840777e](https://github.com/frogdb/frogdb/commit/840777e0033e0b1e28f6a442b736ab4ef257e519))
* **dev:** restore lint-ship-cmd-full wiring dropped by 840777e0 ([04b5fdb](https://github.com/frogdb/frogdb/commit/04b5fdb58592ac14a18906516b348c85cc0ae364))
* **dev:** split dev_server.py build/readiness phases, fix memtier exit-2 ([d2955c8](https://github.com/frogdb/frogdb/commit/d2955c82af86c45e6e371c6c6bf3cf935e0fc176))
* **json:** address issue-17 review — port search extractor to the tape, widen the mutation proptest ([c497252](https://github.com/frogdb/frogdb/commit/c4972526df0ea6e157f7345916bc4b483873ed01))
* **lint:** cover just release in ship-cmd-full gate ([13d4e8f](https://github.com/frogdb/frogdb/commit/13d4e8f0d86534eed0c4c11eeb937d8a93e6130d))
* **lint:** resolve quint via mise in quint-check recipe ([aacbccd](https://github.com/frogdb/frogdb/commit/aacbccd5bcc806ac6b3d42ec39f120dde22793bf))
* **memarch:** [#19](https://github.com/frogdb/frogdb/issues/19) clippy — slice::from_ref in the slow-log seam test ([490c01e](https://github.com/frogdb/frogdb/commit/490c01e04f06239996992b110b9eb79480db8146))
* **memarch:** [#19](https://github.com/frogdb/frogdb/issues/19) round 2 — scatter batches stay slices, blocking/hop seams extracted and tested, read-ahead realloc proven ([cc3661a](https://github.com/frogdb/frogdb/commit/cc3661aaeb81acb085111dd1a18f5634f13191af))
* **memarch:** [#21](https://github.com/frogdb/frogdb/issues/21) release the queue-time charge before the shard round trip ([61249f1](https://github.com/frogdb/frogdb/commit/61249f166e970557c25b2a3140640c347a623200))
* **memarch:** address issue-14 review findings ([3446293](https://github.com/frogdb/frogdb/commit/3446293ae818f2acac3e7183a6c8939925fba0b0))
* **memarch:** clear two clippy denials in the lock audit's new tests ([f5cc422](https://github.com/frogdb/frogdb/commit/f5cc422114f4f38ce70511ec1d6d16e2f6f7e0c2))
* **persistence:** --force-fresh-data-dir refuses beside foreign entries ([d5839a1](https://github.com/frogdb/frogdb/commit/d5839a155bb3c6fca096a39b6544d236e858d3fa))
* **persistence:** carry the covered sequence into the WAL watermark, not a post-hoc read (spec-gaps 12) ([eedb76d](https://github.com/frogdb/frogdb/commit/eedb76d03f89210d25c2b843db4d2a8f1f36c956))
* **persistence:** checksum the WAL watermark body; pin the group-commit rule ([47c5cc3](https://github.com/frogdb/frogdb/commit/47c5cc332a5423432e5c925a9914c768461ea74c))
* **persistence:** close cross-CF flush divergence in RocksStore::flush() (spec-gaps 03) ([90c76a7](https://github.com/frogdb/frogdb/commit/90c76a78fe3c079731d881349e80bb075fdd92f3))
* **persistence:** drop the last trim before split_whitespace in the watermark test ([bcb44c2](https://github.com/frogdb/frogdb/commit/bcb44c24b62e7b1f70682e67ca565e19161ec23d))
* **persistence:** drop the redundant trim before split_whitespace ([f79dc2d](https://github.com/frogdb/frogdb/commit/f79dc2d056c6769b96c522064d1cdf4727975e89))
* **persistence:** gate the ack on sync durability (spec-gaps 01) ([477c28e](https://github.com/frogdb/frogdb/commit/477c28e9f9830ba421155da209e72e0a620213d7))
* **persistence:** give WAL failures a taxonomy — latch, truncate, fail-stop (spec-gaps 02) ([3bdbf75](https://github.com/frogdb/frogdb/commit/3bdbf75a787d61fa49fab5852f9334baadd5e726))
* **persistence:** install the write-buffer manager on the DB options ([c4727be](https://github.com/frogdb/frogdb/commit/c4727be1221076f6d9b7b1de383c1d7cbb3a1dfb))
* **persistence:** stamp the data-dir identity before the install (spec-gaps 20) ([88d62f2](https://github.com/frogdb/frogdb/commit/88d62f2e3fae3d275dae6c269a1729259bb4ec4a))
* **protocol:** sanitize dynamic simple-string replies via SafeStatus newtype ([18b7eca](https://github.com/frogdb/frogdb/commit/18b7eca8b8a464ef956c31778488f532cc1d5582))
* **replication:** a breached full-sync flush hold aborts the sync ([ddf45af](https://github.com/frogdb/frogdb/commit/ddf45aff21918c5e5084dc0a58fd78f00c9f62cd))
* **replication:** bound and chunk the live-dataset full-sync receive ([a25a34d](https://github.com/frogdb/frogdb/commit/a25a34d0b920adff34e8ac04b7fc9142f65d0d41))
* **replication:** close issue 28 — stale-gate spec reconciliation, stranded-promotion gap ([0e87e7b](https://github.com/frogdb/frogdb/commit/0e87e7b26a39130c65751d57293b87f97a7aff89))
* **replication:** drop redundant trim() before split_whitespace in fullsync grant test ([6edb201](https://github.com/frogdb/frogdb/commit/6edb2016de2446e5cd1b9870a607a3f122ef4dee))
* **replication:** make the replica soft limit fire on a stalled feed ([6f4e539](https://github.com/frogdb/frogdb/commit/6f4e5398bb3804973fb282f1808ebd608b39682c))
* **replication:** RecordingFeedAccount keeps zero reports at any shed_at ([cde0fc3](https://github.com/frogdb/frogdb/commit/cde0fc33e047c13ac9c0b3cfb4b7a456f6a66efa))
* **scripting,server:** re-sync REDIS_VERSION_NUM and INFO section order with the 8.6.0 bump ([04b195d](https://github.com/frogdb/frogdb/commit/04b195d1d1fbd7b4c39c90374f477c8490a1b8eb))
* **scripting:** cross-shard script calls under thread-per-core ([ff0e68f](https://github.com/frogdb/frogdb/commit/ff0e68f852e265ef84c18568c158687a110e58db))
* **server:** address [#20](https://github.com/frogdb/frogdb/issues/20) review round 1 — threshold params, partial-apply error, naming ruling ([b858210](https://github.com/frogdb/frogdb/commit/b85821009636464ae168269de71b90ea4f1fdd7b))
* **server:** allow the argument count on EvalKind::into_message ([3318994](https://github.com/frogdb/frogdb/commit/33189948a24b8b8eb48e8caac1837b9232b27b61))
* **server:** charge transient reply accumulators to the network-output budget ([e090f03](https://github.com/frogdb/frogdb/commit/e090f03357d8dbf4fa52f47deced70e24b4cbdbf))
* **server:** CLIENT PAUSE bypasses for blocking commands, honors their own deadline ([bc1a5c8](https://github.com/frogdb/frogdb/commit/bc1a5c88c1b2fef95201264c5ec9137ecca0014c))
* **server:** cluster slot redirect outranks the -MASTERDOWN stale gate ([3ecdbb0](https://github.com/frogdb/frogdb/commit/3ecdbb0ea80ac4048400c0dca9b4eb8a9b055ab5))
* **server:** drop needless as_deref in stale-gate replication tests ([51f0526](https://github.com/frogdb/frogdb/commit/51f0526ece0330570526440545908884d213304b))
* **server:** parse the output-buffer limits before the boot commits to anything ([9758268](https://github.com/frogdb/frogdb/commit/9758268d5ffdc4c43fc067325c71add7cb6e4f8b))
* **server:** set the blocked mirror before the shard registration it describes ([120d01c](https://github.com/frogdb/frogdb/commit/120d01cfb800f7ef7aec99b2809681c591bc025d))
* **server:** stop the RocksDB memory ticker at shutdown ([a58a674](https://github.com/frogdb/frogdb/commit/a58a674deeaa77f6b1572b44de6b64365b055160))
* **server:** the RocksDB metrics ticker must not own the store ([1ccc37e](https://github.com/frogdb/frogdb/commit/1ccc37ed3f5429c4ce469d09069e4e4b55ac42e3))
* **server:** wire ClientRegistry::update_multi_state to real MULTI transitions ([5b84494](https://github.com/frogdb/frogdb/commit/5b844945e5a3667221d4b73e6c6808a0677a997b))
* **spec-gaps:** drop stray duplicate of issue 16 left in issues/open/ ([6fd3cda](https://github.com/frogdb/frogdb/commit/6fd3cdace2b131e779f2fc4ee50a336c657d3da6))
* **table:** a promoting victim walk must move the generation ([98e92db](https://github.com/frogdb/frogdb/commit/98e92dbef5421d0c2fcefa780e0363f3ad467292))
* **table:** close the route that defeated `Send` from safe code ([6988ef1](https://github.com/frogdb/frogdb/commit/6988ef1920bf855405f26556f5b9dac9ceef0274))
* **table:** hand the record back to its word when a write unwinds ([d7485fc](https://github.com/frogdb/frogdb/commit/d7485fc5caf4234cb2f87cffe41aab6caf7fe8af))
* **table:** keep the tagged-pointer round trip provenance-clean ([b42a63c](https://github.com/frogdb/frogdb/commit/b42a63c06516358c6744b5f0a9ac905417378f21))
* **table:** let growth past 2^16 segments degrade instead of abort ([4f1f5af](https://github.com/frogdb/frogdb/commit/4f1f5afdc35b62dd605c791c4aa549d56de13742))
* **table:** make the byte the SIMD load reads past `fp` a real field ([be1fa1f](https://github.com/frogdb/frogdb/commit/be1fa1f46e23cb486d4ac239ca363e1f102b9e9f))
* **table:** pin the words to their thread, not just the record ([44d279d](https://github.com/frogdb/frogdb/commit/44d279d285f9eef83c8ef57b7cd3e63c19930d5c))
* **telemetry:** use is_multiple_of in jemalloc page-alignment assertion ([1f06dce](https://github.com/frogdb/frogdb/commit/1f06dcebce0cbc1cbcec64c4c3ee522e9de5c822))
* **test:** parse COMMAND DOCS GET reply by field name, not position ([4e52f71](https://github.com/frogdb/frogdb/commit/4e52f71f47824d45ba4aeb98cca5e1e880ab88ec))
* **tests:** drain the startup probe before counting connections against maxclients ([8a04074](https://github.com/frogdb/frogdb/commit/8a04074c6c0722b9c58cc3a3fd433e720bb29843))
* **tests:** restore integration_pubsub's non-turmoil gate ([22bf8c8](https://github.com/frogdb/frogdb/commit/22bf8c884242675262fa09b90f59a3fff6927d47))
* **test:** switch maxmemory-policy before OBJECT IDLETIME/FREQ checks ([7bde019](https://github.com/frogdb/frogdb/commit/7bde019c89cb318ccabb783477a5353d8c215c26))
* **tracking:** bound TrackingTable::lru_order independent of key_to_clients ([7610b9a](https://github.com/frogdb/frogdb/commit/7610b9a33da4f95e3899d7b7c9f7dcfa6d21b52a))
* **txn:** bump only the shrunk hashes' slots on a field-expiry sweep ([2f839ee](https://github.com/frogdb/frogdb/commit/2f839eeb64916fbfb94594a472eca6fda06a41ba))
* **txn:** carry the routing generation to the shard and recheck watches after the pause ([f05275b](https://github.com/frogdb/frogdb/commit/f05275bf998c8786eae1f1900f8da2e8ce15c906))
* **txn:** fan WATCH out per shard instead of refusing cross-shard batches ([d3f9de6](https://github.com/frogdb/frogdb/commit/d3f9de6737184994a97da4943e8a7c80779d61c7))
* **txn:** fold only live watched shards, route dead watches per shard ([71d2bee](https://github.com/frogdb/frogdb/commit/71d2beeabfc6e0c60db075ad2bac6d982ca2dca8))
* **txn:** make EXEC's empty-queue fast path consult the watch set ([0708058](https://github.com/frogdb/frogdb/commit/0708058aefa2da247097e526f6d0d66999126a38))
* **txn:** resolve the transaction target before charging the rate limiter ([cb6c5c3](https://github.com/frogdb/frogdb/commit/cb6c5c3776295bebf476b73292fff1c01e1b7848))
* **types:** box SET-GET old value; zset value growth crossed clippy variant threshold ([7dd9264](https://github.com/frogdb/frogdb/commit/7dd92642234ac34833937210268e6ab9f3544f67))
* **types:** review round 1 — box Value::SortedSet, slot-based range removal, regen config docs ([1744dd8](https://github.com/frogdb/frogdb/commit/1744dd88de57a705890976eb9154c341f782fddf))
* **types:** review round 1 — segment byte cap, lazy decode, degenerate bounds ([f7f1216](https://github.com/frogdb/frogdb/commit/f7f12169ffa9e8d40e1650d9fe04076711b2cbdd))
* update list call sites for slice-returning accessors ([e5ec6e7](https://github.com/frogdb/frogdb/commit/e5ec6e791060415799a10d0df087b7ae78bd2f41))
* **vll:** drop an abandoned continuation park instead of holding the barrier ([d5ddbc0](https://github.com/frogdb/frogdb/commit/d5ddbc02c5146118d90a14e91de30db3c1800bb7))
* **vll:** escalate a write-path panic to process fail-stop ([bb49fa8](https://github.com/frogdb/frogdb/commit/bb49fa8a5d6f9dcf16d3beb615a838745f6bca8a))
* **vll:** give a scatter one absolute deadline instead of one per receiver ([7dfe28e](https://github.com/frogdb/frogdb/commit/7dfe28e60993383fdb0d7af6f0038cde2fdcb689))
* **vll:** wound-wait on the SCA path so opposite shard orders cannot deadlock ([7f3f3e5](https://github.com/frogdb/frogdb/commit/7f3f3e526b24f3dadd3a4815b4f47716dea963b7))
* **zero-copy:** close review round 1 on the parse-path escape points ([a627fa2](https://github.com/frogdb/frogdb/commit/a627fa25482f98f47cab764298eb706cd5bec0ac))


### Code Refactoring

* **cluster:** drop the unused RoleController blanket link adapter ([23c0c1c](https://github.com/frogdb/frogdb/commit/23c0c1c36404e42968b152a0e081134dbf94803a))
* **json:** port command + search seams to the tape API ([51657a0](https://github.com/frogdb/frogdb/commit/51657a06561d3f98a3dbaf1ceda563770b360c89))
* **net:** launch a shard from a body constructor, not a built future ([87fb4f7](https://github.com/frogdb/frogdb/commit/87fb4f7b2dc647ebf647d64d74cb70c2ab1dc45a))
* **persistence:** name the pending-sync-target pair via a type alias ([6074a06](https://github.com/frogdb/frogdb/commit/6074a06172f6ebdf17d1cf205cfc6dd662042571))
* **persistence:** name the wait target, count lost function libraries (spec-gaps 05) ([09a5c08](https://github.com/frogdb/frogdb/commit/09a5c083887805392b6ec13ce3e397d04548c4ff))
* **replication:** extract replica-session feed-gate sequencing as pure step (issue 26 option 1) ([e31fee9](https://github.com/frogdb/frogdb/commit/e31fee9216eb7c2d9877e71a7e6471866e8dbcaa))
* **specs:** re-point five cross-references the Quint split left dangling ([5055f68](https://github.com/frogdb/frogdb/commit/5055f6818e45c37267dd0c311d6c65bbf6d53285))
* **specs:** split the cluster Quint models into four files each ([8ea4089](https://github.com/frogdb/frogdb/commit/8ea40890b3c8caf1e4bbd0581d97969c83880c96))
* **table:** make the raw slot/bucket accessors crate-private ([fc19193](https://github.com/frogdb/frogdb/commit/fc19193e032fd7f13cb5f9ae2c859e25f6879e46))
* **vll:** pass a scatter lock request as one value, not seven arguments ([0effb30](https://github.com/frogdb/frogdb/commit/0effb30da496aaccdb3b3cdace45052ed37ba2b7))


### Performance

* **cluster:** read the node table in place for the quorum verdict ([bc89b87](https://github.com/frogdb/frogdb/commit/bc89b87525a62b33dc2ccc0a85fbea0fdeccde0e))
* **memarch:** skip compaction handle scan for fully dead blocks ([b603871](https://github.com/frogdb/frogdb/commit/b603871a4b0d5ffc606c8692a9d8bb4f4dcfb7c2))
* **replication:** maintain the sequencer's held figure incrementally ([712451e](https://github.com/frogdb/frogdb/commit/712451ef92e22eef8b3bf1d6977b550567aaac07))
* **telemetry:** make jemalloc observable — real mallctl stats, MEMORY PURGE, INFO memory ([56c9019](https://github.com/frogdb/frogdb/commit/56c9019d86b8d97fd77f040557635eb711094f26))
* **types:** drop the per-list limits field and replace in place on LSET ([7a3688f](https://github.com/frogdb/frogdb/commit/7a3688fc5ad2421cf8c9087a4ee4768ad6b324b5))
* **types:** store JSON documents as a tape instead of a node tree ([cda0d82](https://github.com/frogdb/frogdb/commit/cda0d82eae4ef4341f8419ec5a5e5603c741528e))

## 0.1.0 (2026-04-02)


### Features

* add `just load` target for continuous load generation ([3555c0b](https://github.com/frogdb/frogdb/commit/3555c0bb5e1fb1f3a35940d112a68826a9de78c8))
* add 4 high-value fuzz targets for untrusted input paths ([c453cbd](https://github.com/frogdb/frogdb/commit/c453cbd8f2e33de517352c56c914eb0479d231f6))
* add 7 fuzz targets and fix OOM bugs in deserializers ([70cb1be](https://github.com/frogdb/frogdb/commit/70cb1bec82754410c13d2f9f8a37481b7a0a0ff0))
* add CI/CD pipelines, Helm chart, and Terraform modules for multi-cloud deployment ([1f89b9a](https://github.com/frogdb/frogdb/commit/1f89b9aefd7af2f98980391d2146fafdb02ae9c1))
* add cluster benchmark infrastructure for multi-shard scaling comparison ([1cd6b38](https://github.com/frogdb/frogdb/commit/1cd6b38fb4a8a99866dd68548120ef842348a845))
* add code coverage with cargo-llvm-cov and Codecov CI integration ([e7404df](https://github.com/frogdb/frogdb/commit/e7404df4abbde8a67a168b4da5575830230f6f56))
* add Debian packaging with deb-gen code generator and APT repository ([821efbf](https://github.com/frogdb/frogdb/commit/821efbf9f19ff48f03851b32b833c9f72a4bd565))
* add Docker builder image and system RocksDB verification ([2c50891](https://github.com/frogdb/frogdb/commit/2c508912d54006d7370e0e2eb494f0e7fdc66bbf))
* add frogdb-debug crate to workspace and wire into server ([5858ccd](https://github.com/frogdb/frogdb/commit/5858ccdbf9b03d934e0c8bab6ce87bbfb9db3ab5))
* add frogdb-debug crate with diagnostic web UI ([5d0bd3f](https://github.com/frogdb/frogdb/commit/5d0bd3f41fbe5185f29b31b4d966bde36ab7cf94))
* add geo_ops and ts_label_filter fuzz targets ([75385c3](https://github.com/frogdb/frogdb/commit/75385c3b975994d809dd7f0357f7e8ade56bb5d7))
* add lefthook pre-commit hooks for formatting and lint checks ([583b22e](https://github.com/frogdb/frogdb/commit/583b22e879bdbf5c9adede944cec5e33f0733376))
* add replication-mode finalization, version metrics, and observability for rolling upgrades ([02dc9b6](https://github.com/frogdb/frogdb/commit/02dc9b6d63173a23b158a78f5e51deaf35cc1c5d))
* add rolling upgrade infrastructure (version tracking, gating, CLI) ([c1d09f0](https://github.com/frogdb/frogdb/commit/c1d09f0991e3b724e894927aa214fc7ee62f9766))
* add RPOPLPUSH and ZREVRANGE, fix Redis compat across data types ([6640dd9](https://github.com/frogdb/frogdb/commit/6640dd91c1595a3f481047af0d55b1e674999e25))
* add TLS support with dual-port plaintext/TLS, mTLS, and config infrastructure ([d7d855a](https://github.com/frogdb/frogdb/commit/d7d855a957db37e30925c8b94ab19fdded443349))
* auto-generate config reference docs from Rust source code ([283c6ab](https://github.com/frogdb/frogdb/commit/283c6abe7b3e09be352680788cb182bc8b407f1a))
* bundle Grafana dashboard in Helm chart and add as release asset ([9b597f6](https://github.com/frogdb/frogdb/commit/9b597f60c5ea8e872fa94a34c1eae6950722f6fb))
* close rolling upgrade test gaps with real version gate, CLI tests, and operator awareness ([7ec1799](https://github.com/frogdb/frogdb/commit/7ec179972bf2a5762afe8755d76acdf48dadee5e))
* expand debug UI with embedded assets, JSON APIs, and config display ([da77649](https://github.com/frogdb/frogdb/commit/da776494c421c66233dae6a2a92c39c390c2e845))
* expose admin HTTP port in test harness and add admin health test ([2772249](https://github.com/frogdb/frogdb/commit/277224918723451c782c2d7bafcbb3132fb9901f))
* extend TLS to cluster bus, replication, and HTTP endpoints ([a0b5de8](https://github.com/frogdb/frogdb/commit/a0b5de88ce9500e8ccdfb33b629789accf6480c3))
* improve Redis compatibility across commands and protocol handling ([6ce7b59](https://github.com/frogdb/frogdb/commit/6ce7b596a2130e01436847fa30e61352e8ddec88))
* improve Redis compatibility across commands and protocol handling ([d0dbbd9](https://github.com/frogdb/frogdb/commit/d0dbbd992e0488b3bab5bb037cb07d125282e6fa))
* **metrics:** add debug web UI module for server inspection ([d430549](https://github.com/frogdb/frogdb/commit/d430549cf14b8047adb8939cfc3be11c80c297f5))
* per-suite Redis compat runner with crash/hang detection ([1538837](https://github.com/frogdb/frogdb/commit/1538837e8019da04ac72ea17a46a49831c91ac79))
* redesign debug dashboard with metrics charts, client tracking, and Simple.css ([cad54a5](https://github.com/frogdb/frogdb/commit/cad54a5aaf26db61e303c50322b81c33449ae596))
* switch TOML config keys to kebab-case and add CONFIG param metadata to docs ([2e15c18](https://github.com/frogdb/frogdb/commit/2e15c188bbac2f8e709432fd922e1a4f17707989))
* un-ignore 18 more redis regression tests (batch 3 quick fixes) ([a71f21f](https://github.com/frogdb/frogdb/commit/a71f21f9727913ab218012166910d1c17f22928a))
* un-ignore 31 more redis regression tests (Tier 1C + Tier 2 batch) ([74641c0](https://github.com/frogdb/frogdb/commit/74641c0bd39c2b848110162b72ac27473e647221))
* un-ignore 50 more redis regression tests (batches 4-6) ([6560f16](https://github.com/frogdb/frogdb/commit/6560f16196994a33dab32cfd7aaf5aa34e4c9482))
* wire frogdb_shard_queue_latency_seconds histogram via ShardSender/ShardReceiver newtypes ([6964d65](https://github.com/frogdb/frogdb/commit/6964d65ff6279b6d841675922dc4e82a39ff453b))
* wire PrimaryReplicationHandler through connection pipeline for PSYNC handoff ([a428859](https://github.com/frogdb/frogdb/commit/a4288593ff23fc940792dfa31cd136c116f6b9ba))


### Bug Fixes

* accept case-insensitive engine name in FUNCTION LOAD shebang ([1d779a5](https://github.com/frogdb/frogdb/commit/1d779a5179ac52da84c5d0966dd9b6efca28dd96))
* adapt to rand 0.10 API changes and resolve clippy warnings ([d7cf4ac](https://github.com/frogdb/frogdb/commit/d7cf4acd47bf1d9479ff5d63f1c5746848892d4f))
* gate TLS test modules behind cfg(not(turmoil)) ([3cb0875](https://github.com/frogdb/frogdb/commit/3cb0875193ec6fad72e750f58471d4231a227f76))
* harden config validation, wire dead config fields, and extend CONFIG SET ([adb5602](https://github.com/frogdb/frogdb/commit/adb56025d4124aba4798cca6a6aa78ee77cda27c))
* make LIBCLANG_PATH configurable for Linux compatibility ([3d046f3](https://github.com/frogdb/frogdb/commit/3d046f30420d4377a4d1f2e03a4714ab1e4a571f))
* make MULTI/EXEC transaction side effects atomic ([5160323](https://github.com/frogdb/frogdb/commit/51603233d076cea6d2d4c890129cfa94be7ebbd0))
* patch OOM and catastrophic backtracking found by new fuzz targets ([2c9cfce](https://github.com/frogdb/frogdb/commit/2c9cfcede893c42f7c2b852493395d2bb860083b))
* repair 42 broken markdown links in docs/todo ([8021b97](https://github.com/frogdb/frogdb/commit/8021b977de472d7bf5081c900c31875828c09862))
* repair broken links and stale URLs in website docs ([aa7ae5a](https://github.com/frogdb/frogdb/commit/aa7ae5a648fb565358f0308e749054548654446d))
* replace `?` with `if let` and normalize early-return patterns to satisfy clippy ([fe10537](https://github.com/frogdb/frogdb/commit/fe105376d8b70926bbee860098c11a0a55a25410))
* replace panicking lock methods with fallible error-returning variants ([cfdec13](https://github.com/frogdb/frogdb/commit/cfdec1382b6a3f50f11dc74e0e0593928349cffa))
* resolve breaking API changes from dependency bumps ([9886cfd](https://github.com/frogdb/frogdb/commit/9886cfd22e7885f3d2b250de8c560e6ec3e530f2))
* resolve CI check failures across formatting, lints, licenses, and tests ([3401b0f](https://github.com/frogdb/frogdb/commit/3401b0f0d260c90386300152b0a5bd02f8e23786))
* resolve CI failures across 6 jobs ([12df7f3](https://github.com/frogdb/frogdb/commit/12df7f34fa64d72a80a283b6e7c4518c6bb04183))
* resolve CI failures across test, build, link-check, and release workflows ([aff6a82](https://github.com/frogdb/frogdb/commit/aff6a82c4a4bd00449c474422324e673c245158e))
* resolve clippy warnings in cluster, server TLS init code ([00061cd](https://github.com/frogdb/frogdb/commit/00061cd30866c4f1f2987dd99fb708df01b48bdd))
* resolve clippy warnings in regression tests and TLS tests ([4bad580](https://github.com/frogdb/frogdb/commit/4bad5808710632f766e2e93f90d34e71f95f6812))
* resolve compilation errors when building with turmoil feature ([686520f](https://github.com/frogdb/frogdb/commit/686520f68864a149189117f3fc6b20bb00ce7477))
* resolve expression parser crash and HTTPS test race condition ([447ef2b](https://github.com/frogdb/frogdb/commit/447ef2b2ff9d8061b5079e9194727505311817b3))
* resolve remaining CI failures and fuzzer bitmap overflow ([6514304](https://github.com/frogdb/frogdb/commit/6514304a8331f6f522f90f3eeda7423dc968bf30))
* separate admin HTTP API port from admin RESP port ([73030e8](https://github.com/frogdb/frogdb/commit/73030e853a00ebbae9a27a2c8f179129c7e4ee83))
* set CC/CXX=clang in Docker builder to fix cc-rs build failure ([aec8732](https://github.com/frogdb/frogdb/commit/aec873290b4a4143e5a196d2ece16e5062c74b56))
* set initial release version to 0.1.0 ([502a5f0](https://github.com/frogdb/frogdb/commit/502a5f0bc48c0660cc23cd2451e9cfddab451b58))
* support online certificate reload for outgoing TLS connections ([7eba275](https://github.com/frogdb/frogdb/commit/7eba2757884157d13c84726de7af7c9453da3c1d))
* un-ignore 32 redis regression tests (Tier 1 quick wins) ([c3cc7a4](https://github.com/frogdb/frogdb/commit/c3cc7a47f711b6d0a0f4e9c41c5e5be0fa8534cd))


### Code Refactoring

* add frogdb-macros crate with `#[derive(Command)]` proc macro ([9db0c81](https://github.com/frogdb/frogdb/commit/9db0c8143eb573c3cbe2bb377e8d84c6fd013366))
* add ServerWideOp enum and migrate server-wide command routing ([4e3d8dc](https://github.com/frogdb/frogdb/commit/4e3d8dcbdacc3d7e0b778d2e56e82d69722c925b))
* architecture smell audit — facade methods, function splits, type decomposition ([65081ec](https://github.com/frogdb/frogdb/commit/65081ecaffbc1ed0c35d975ba0a1f6cbc9bdf6d9))
* bind all server listeners eagerly to fix TOCTOU port races ([6a5b988](https://github.com/frogdb/frogdb/commit/6a5b98807ea1f4c4ea8374dfc608603a700c865e))
* consolidate docs into website, remove sync pipeline ([67cd93b](https://github.com/frogdb/frogdb/commit/67cd93b890c083b18b65e11e48bd9587391a1a9d))
* consolidate HTTP servers and add bearer token auth ([6060d77](https://github.com/frogdb/frogdb/commit/6060d775c7a0c644600fce0bfd1469a670006627))
* consolidate metrics architecture — absorb LatencyBandTracker into MetricsRecorder and move recorder to ObservabilityDeps ([203ae46](https://github.com/frogdb/frogdb/commit/203ae465bda3ad774770223012a5bee5d2af537e))
* **core:** split shard module into focused submodules and add request flow spec ([600b71e](https://github.com/frogdb/frogdb/commit/600b71ee3a4c6acf3c19b3b0ad7094c55ee0ddde))
* expand link-check scripts to cover Snappy and zstd, rename to linkcheck-* ([f992952](https://github.com/frogdb/frogdb/commit/f99295255a595fc95849867b90c24296ddbf11eb))
* extract acl, cluster, persistence, and scripting into dedicated crates ([c52bfa8](https://github.com/frogdb/frogdb/commit/c52bfa88b10a0160d1c4fa9067883b7091531b50))
* extract CLIENT, CONFIG, LATENCY, MEMORY, and SLOWLOG handlers into submodules ([611e8ca](https://github.com/frogdb/frogdb/commit/611e8ca89eb388c428300ec536c5a3c5ed8ed033))
* extract command dispatch logic into connection/dispatch.rs ([9e41961](https://github.com/frogdb/frogdb/commit/9e41961a838abacdff8c189684297574fbdc9cfd))
* extract commands, replication, and vll into dedicated crates ([083456d](https://github.com/frogdb/frogdb/commit/083456dd038b9afbc4d2786bf577bc9306902445))
* extract connection handlers into modules and add lock safety extensions ([f777112](https://github.com/frogdb/frogdb/commit/f77711286b66898b7b21f3b75e6204bd2174149c))
* extract frogdb-types crate and remove frogdb-debug crate ([5475093](https://github.com/frogdb/frogdb/commit/54750934e05fff6ef50fc6c63829c27343040a89))
* extract RocksDB check scripts from Justfile into Python scripts ([a1f7e22](https://github.com/frogdb/frogdb/commit/a1f7e223bfa4fc68a070e071581a3de52895da15))
* extract ShardObservability::reset_stats, remove unused AdminHandler ([48185fb](https://github.com/frogdb/frogdb/commit/48185fbfe0059deb2bc29dc11140522ad1857eac))
* extract traits into dedicated modules and add observability abstractions ([49a6a49](https://github.com/frogdb/frogdb/commit/49a6a497419ff89bc986229e7c0b4cf2347f337e))
* implement std Error trait on domain errors and eliminate panics ([fa8c2c9](https://github.com/frogdb/frogdb/commit/fa8c2c94129a4f5c7704289ce9506dd8a84f3159))
* **json:** introduce macros to deduplicate JSON command boilerplate ([a626c6c](https://github.com/frogdb/frogdb/commit/a626c6c710b5ce104834f62131bea59483eb92fe))
* **metrics:** add typed metrics proc macros and dashboard codegen ([30ad227](https://github.com/frogdb/frogdb/commit/30ad227625a2697b6100a3fe75d2c94c803b4f52))
* move basic commands from server module to commands module ([8f2e848](https://github.com/frogdb/frogdb/commit/8f2e848aa79f6fd7d90c75eea153df63088c78ed))
* move docs/todo to top-level todo directory ([0c2a793](https://github.com/frogdb/frogdb/commit/0c2a793ed2faceb936194c93f963b22c118ab403))
* move replication commands into commands module ([8066ec6](https://github.com/frogdb/frogdb/commit/8066ec6aca78842b8d820d05b47d9bbe74e30b7a))
* **protocol:** split Response into WireResponse and InternalAction ([8167d24](https://github.com/frogdb/frogdb/commit/8167d2434647bc75ad4a21307bf6a02cd5a3a7e9))
* rename frog-cli to frogctl ([74cd151](https://github.com/frogdb/frogdb/commit/74cd15100e1ad6e15ee710ba0fbbfc1a5343adc3))
* rename frogdb-metrics to frogdb-telemetry and split debug crate ([85e9d27](https://github.com/frogdb/frogdb/commit/85e9d27765ee7e2369b364caf57fbb037273c8ec))
* rename frogdb-metrics to frogdb-telemetry and split debug crate ([1329984](https://github.com/frogdb/frogdb/commit/13299846d3cd8fce3d63cede2bb16a132453c374))
* rename testing/load-test to testing/load ([617f364](https://github.com/frogdb/frogdb/commit/617f364d003c4b2a768c57ae1b440d6f1bb45c40))
* replace Jepsen per-test Justfile targets with unified Python runner ([8397521](https://github.com/frogdb/frogdb/commit/839752110cb040b14cbf1f839f116d8fa18be41f))
* replace JSON with postcard binary codec and LengthDelimitedCodec for cluster RPCs ([64b5796](https://github.com/frogdb/frogdb/commit/64b5796ea1290ca8650a891d9cc8dc2535f8742c))
* replace manual RESP string parsing in replication with redis-protocol codec ([b785b44](https://github.com/frogdb/frogdb/commit/b785b44de7f6af1151d92384aa3fbd23f3b766ee))
* **server:** split server module into basic_commands, register, and util submodules ([e030c40](https://github.com/frogdb/frogdb/commit/e030c40501255c27f37d27e8d3478527f5fa3683))
* split connection handler pubsub, scatter, scripting, and transaction handlers into separate modules ([1546477](https://github.com/frogdb/frogdb/commit/154647724457a22e9e0cecd7e2b43eb58b21b133))
* split connection.rs into focused submodules ([680272f](https://github.com/frogdb/frogdb/commit/680272f6e6d9cb3ff7997f8896ec54310d24cca1))
* split large modules into submodules for acl, commands, core, and server ([2e69b8f](https://github.com/frogdb/frogdb/commit/2e69b8f0df38d202758e97fb81bd95859529ffc7))
* split sorted set commands into focused submodules ([41d3715](https://github.com/frogdb/frogdb/commit/41d37153fca9179e14c03d633d6f3c934bd1686e))
* split store and sorted_set into modules, add key extraction macros ([ed6c0e1](https://github.com/frogdb/frogdb/commit/ed6c0e15b6218e00daad8a86f30f98bc4495c8b7))
* **test:** split concurrency test mocks into dedicated modules ([76110a2](https://github.com/frogdb/frogdb/commit/76110a2fd67b896ca9d02cbee4a76e57bdcbbf88))
* **tests:** reduce boilerplate by adopting shared test helpers ([5312159](https://github.com/frogdb/frogdb/commit/5312159786b45891577ae86aa1bc296f2eb223cd))


### Performance

* add faster linking, `check` alias, and lean dev debug profile ([93ca447](https://github.com/frogdb/frogdb/commit/93ca447f18f2b149f1f6dc93b36d196671416b33))
* batch multi-response writes to reduce flush syscalls ([9ea945b](https://github.com/frogdb/frogdb/commit/9ea945be6f07f05555f38381bd9a4eb28c3db09c))
* copy-on-write store reads and RocksDB I/O tuning ([a51b7a9](https://github.com/frogdb/frogdb/commit/a51b7a91857d5358562d7896c5aa5eb7ecd69bbe))
* make cluster load test threads/clients configurable and skip cached memtier image build ([52d308a](https://github.com/frogdb/frogdb/commit/52d308a83d1ab7f2e6e539c9edbde15989e81a9b))
* reduce hot-path allocations across SCAN, RESP3 encoding, glob matching, and sorted set range removal ([f91d67c](https://github.com/frogdb/frogdb/commit/f91d67c5d64e9f20d28c6a9724e76edaab00d7dd))
* reduce per-request allocations and enable TCP_NODELAY ([97b06cd](https://github.com/frogdb/frogdb/commit/97b06cdaabb269c34f0416e50cc40abec64f9008))


### Dependencies

* bump the rust-dependencies group across 1 directory with 25 updates ([67a9ef3](https://github.com/frogdb/frogdb/commit/67a9ef3c08660aadadbb567cfe2a932bd43777f5))
* bump the rust-dependencies group across 1 directory with 8 updates ([79e98a9](https://github.com/frogdb/frogdb/commit/79e98a969503d07989b438e90159090c5eb4bbd8))

## [Unreleased]
