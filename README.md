# weirdnet-agent

> Note: this crate, `weirdnet-agent` (singular), is unrelated to the private `WeirdBrains/weirdnet-agents` repo (plural), which only holds the shared `AGENTS.md`.

The shared agent runtime for [WeirdBrains](https://weirdbrains.com) apps. Morph's Companions are its first user. Apps
supply a model, tools and an approval UI; this crate runs the loop, enforces the policy and
records what happened.

- `AgentSession::run`: one task. Calls the `ModelBackend`, checks each tool call against the
  `Policy`, asks the `Approver` when needed, charges the `Budget`, runs the tool with a timeout
  and the task's `CancelToken`, and streams `AgentEvent`s (text deltas, approvals, skipped-approval
  notices, tool start/finish, trace steps). Tool results reach the model wrapped as untrusted
  data, with the trace step ids it may cite.
- `Tool`, `ToolSource`, `LocalTools`, `ToolRegistry`: in-process tools now; MCP servers and
  remote nodes plug in as further sources. Per-source and per-tool switches; tier overrides
  can only make a tool stricter.
- `Policy`: tiers `Read` (attached content), `Navigate`, `Research`, `Interact`, `Never`;
  per-agent, per-site `Off` / `Ask` / `Act` grants; task approvals; revocable standing
  allows ("Always allow") for navigate (one site or everywhere) and research (optionally one
  provider), for one agent or all agents. Off always wins, signed-in research is never covered
  by a standing allow, and an all-agents allow covers an External agent only after its first
  approval.
- `Budget` / `BudgetTracker`: searches, pages (+ extensions), concurrency, per-page and per-task
  time, tokens kept per page, model steps. Defaults: 3 searches, 12 pages (+5), 2 at a time,
  15 s per page, 90 s of tool time per task (model turns and approval waits don't count), 4k
  tokens per page.
- `Trace`, `TraceStep`, `Citation`: every search, fetch, tool call, approval and notice is a step
  with its agent, node and session (logged out or signed in). `validate_citations` rejects a cited
  URL that none of its steps fetched; `retain_valid` drops such citations before display.
- Everything that is stored or synced implements serde.
- `Message::content` is a `Content`: text, or OpenAI-style parts (`ContentPart::text`,
  `ContentPart::image` with a `data:image/...` URL, `ContentPart::audio`, and since 0.5.10
  `ContentPart::video` / `ContentPart::video_bytes`, a whole clip as a `data:video/...` URL in a
  `video_url` part for models that read video natively). Text still goes on the wire as a plain
  string, so text-only messages reach older peers as before; parts need 0.5 on both ends, video
  parts 0.5.10. `Message::needs()` / `Request::needs()` give the `Modalities` (vision, audio,
  video) a model must accept, and `Message::text()` the text alone.

  ```rust
  let ask = Message::user(vec![ContentPart::text("What is in this photo?"), ContentPart::image(data_url)]);
  ```

- `remote`: protocols between one user's own nodes over an app-supplied `Dialer` / `Channel`
  (`codec` frames messages on byte streams, `MemoryDialer` for tests). The serving side gets a
  `Caller` (transport peer plus any presented certificate) and authorizes it.
  - `remote::infer::v2` (`/weirdnet-agent/infer/2`, CBOR): priorities with a queue
    (`Queued{position}`), sampling, seed, response format, tools, raw mode, a per-request answer
    cache mode (`CacheMode`: use, bypass, refresh), reasoning and tool-call
    frames with character offsets, usage and metadata, embeddings, transcription, and an assistant
    prefix so an answer can resume on another node. `infer/1` (JSON) is still served for 0.3 callers.
    Transcription (0.5.8): a `TranscribeRequest` (audio as raw bytes plus its `format`, optional
    `language`, `prompt` and `timestamps`) is served through `InferHost::open_transcribe` and a
    `TranscribeBackend`; the node answers `Accepted`, `Working` keepalives, one `Transcript`
    (`text`, `language`, `duration_ms`, timed `Segment`s) and `Done` with usage.
    Speech out (0.5.11): a `SpeakRequest` (text, a multi-speaker script or raw engine input; a
    preset, designed, cloned or stored `Voice` (a stored voice is one the node already holds, named by id or name), the clone's reference clip as raw bytes with `consent`;
    instructions, language, speed, format, stream) is served through `InferHost::open_speak` and
    a `SpeakBackend` returning an `AudioStream`; the node answers `Accepted`, `Working`
    keepalives, one `SpeechStart` (format, rate, channels), `Audio` chunks of at most 256 KiB and
    `Done` with usage (characters, audio milliseconds). What each speaking model does is its
    `speech::SpeechProfile`.
  - `remote::pool::Pool`: tries nodes in order, cancels a stalled stream (max(15 s, 3× the token
    gap), under the transport's 30 s resume window) and resumes it elsewhere without repeating
    text; continues a stopped answer from a caller's `assistant_prefix` (`Request::continuing`)
    on nodes that resume; embeddings, transcription (`Pool::transcribe`, a `Transcription`),
    speech out (`Pool::speak`, `Pool::speak_stream`; failover only before the audio starts),
    background jobs and catalog subscribe with failover. `RemoteModel` is a
    `ModelBackend` over it, with a local fallback before any token has streamed.
  - `remote::catalog` (`/weirdnet-agent/catalog/1`): which models the nodes have, their state and
    the inputs beyond text they take (`CatalogModel::inputs`; entries without it are text-only),
    and, when the node says, where each came from (`origin`: `hub`, `upload` or `train`) and its
    license (`license`), plus its media and request limits when known (`limits`, a `MediaLimits`:
    `max_images`, `image_tokens`, `image_patch`, `image_edge`, `audio_max_seconds`,
    `audio_tokens_per_minute`, `max_request_bytes`, and since 0.5.10 `video_max_seconds`,
    `video_max_bytes` and `video_frames_per_minute`; each absent when unknown, never defaulted,
    with `image_cost`, `audio_cost`, `video_frames`, `check_video`, `tightest` and `or` helpers
    for sizing and merging). `Catalog::route` picks the model for a request with images, audio or
    video (`inputs.video`, absent from older nodes, so their models never get a clip). The pool
    uses it, so such a request never lands on a model that can't read it: a named model that
    can't, or a pool with no model that can, is a `BadRequest` before any node runs it, and for
    video the message ends with `catalog::VIDEO_FALLBACK` (send frames instead). Requests with parts skip infer/1
    nodes. Frames may be up to 32 MiB (8 MiB before 0.5). Speech-to-text models have
    `Purpose::Transcribe` (`transcribe` on the wire, 0.5.8) and are never picked for chat;
    `Catalog::route_transcribe` picks one for a transcription request. Askers before 0.5.8 get the
    catalog without them, and from 0.5.8 an entry a peer can't read is skipped, not fatal.
    Speaking models have `Purpose::Speak` (`speak`, 0.5.11) and a `SpeechProfile`
    (`CatalogModel::speech`); `Catalog::route_speak` picks one whose profile covers a request.
  - `remote::pool_model`: a model cloud such as [Ymir](https://github.com/WeirdBrains/ymir) as one
    model. `PoolModel` is a `ModelBackend` over the pool with resume on: a node that dies mid-answer
    continues on another (`ModelNotice::Continued`), a chosen model that can't read a turn's images
    is swapped for one that can (`ModelNotice::Rerouted`), and before any text streamed an optional
    fallback runs the turn (`ModelNotice::FellBack`); with none, an unreachable pool is
    `ModelError::PoolUnreachable`. `PoolWatch` follows the catalog (catalog/1 subscribe) as a
    `PoolStatus` (live, searching, unreachable) for model pickers, and `PoolWatch::nodes` is the
    `NodeSource` of the nodes that answered. Notices reach the UI as `AgentEvent::ModelNotice`.
  - `remote::task` runs a whole task on another node (Node companions): events stream back as
    `AgentEvent`s, approval cards are answered on the asking device, cancel stops the task there.
  - `remote::share` (0.5.9): `PoolShare`, a share link for a pool owned by another Weirdnet
    identity: the owner's user id, an optional name and expiry, and the inference nodes (peer ids
    and addresses, direct or relay circuit). No secrets. String forms
    `wnet-pool1:<base64url JSON>` and `weirdnet-pool://share/<base64url JSON>`
    (`to_token`, `to_link`, `parse`, `Display`/`FromStr`); a higher `v` is refused, unknown
    fields are ignored.

Features:

- `pool`: the pool over `weirdnet-net`: `LinkedNodes` finds inference nodes among the user's
  linked devices (roster), `NetDialer` opens streams, `connect` builds the `Pool`. Known
  inference nodes are returned at once; other devices are probed together in the background,
  and unreachable ones are skipped for a while (`with_retry_after`).
- `serve`: `Server` serves infer/1, infer/2 and catalog/1 on a `weirdnet-net` node and announces
  it; `RosterAuth` admits only linked devices (`weirdnet-sync` `Roster::check_caller`).
  `RosterAuth::require_roles(&["ymir.inference"], roles)` also needs one of the device roles the
  user granted (with sync 0.7 or later, `|peer| roster.roles_of(peer)`), refusing others with `role`.
  `Server::start_with(.., ServingExtras::default().tasks(host, auth))` serves task/1 too: each
  task is admitted (`Authorize::admit`, giving `Admitted { peer, roles }`) and built by
  `TaskHost::session_for`, so hosts can scope tools per device or role; the announcement then
  lists task/1.
- `jobs` (0.5.6, needs [weirdnet-sync](https://crates.io/crates/weirdnet-sync) 0.8.2 or newer):
  synced jobs that another device can pick up from the last checkpoint, for example a training
  run. `JobBoard::<P>::open(&SyncHandle, kind)` is a typed layer over the weirdnet-sync job log
  and leases (no second log); apps add only their payload `P`. `post(NewJob)`, `get`, `list`,
  `checkpoints` (the newest 8) and `watch()` read and write `JobRecord<P>`; `claim(id, eligible)`
  takes a majority-vote claim among the devices with the job's `JobPolicy::role` (narrowed by
  `candidates`, plus the app's own check) and returns a `Claim<P>` that renews in the background:
  `term()` and `fence()` fence once-only effects, `checkpoint(CheckpointRef)` records a pointer
  (hash, size, holders), `set_holders`, `progress(json)` (at most once per 30 s), `finish`,
  `fail(reason, retry)` and `pause()`; `lost()` resolves if the lease ran out, a newer term took
  over, or the owner paused or cancelled the job. The owner `pause`s, `resume`s and `cancel`s.
  Defaults: 60 s claims renewed every 20 s, a 5 min wait after a lapsed claim before another
  device may take over, 3 attempts with a 60 s backoff after retryable failures; pauses are not
  attempts. Every device with the role votes with `JobPolicy::configure_voter`'s limits. Claims
  from devices outside the role or candidates are ignored by every device and refused by voters.
  Checkpoints are pointers only: the app moves the bytes. Finished and cancelled jobs older than
  30 days are left out of `list` unless asked for; they stay in the log.
- Sharing a pool with another Weirdnet identity (0.5.9, `pool` + `serve`): the guest uses its
  own device certificate, never the owner's root identity, and gets catalog/1 and infer/2 only.
  On the owner's inference nodes, `serve::GuestAuth::new(profile, &owner_key, policy)` checks a
  guest credential (`encode_credential`: the guest's `NodeCert` plus its user public key) as
  strictly as the roster checks own devices (the key hashes to the user id, the signature
  verifies, the cert is for the transport peer, not revoked, not issued in the future), then asks
  the host's `GuestPolicy` with the `Guest` and a `GuestScope` (`Catalog` or `Infer`) on every
  request. `serve::SharedPoolAuth::new(roster_auth).with_guests(guests)` combines it with the
  roster for `InferHost::authorize` (`authorize_for(caller, GuestScope::Infer)`), tells hosts
  who called (`identify`: `CallerIdentity::Own` or `Guest`), and gives a `CatalogFeed` its
  scoped authorizer; `CatalogFeed::rechecking()` (with the new `CatalogHost::recheck`) closes a
  revoked guest's subscription within `RECHECK_EVERY` (5 s). Without `with_guests`, and on every
  host before 0.5.9, guests are refused (`wrong-user`). On the guest's side,
  `pool::connect_shared(node, &share, &user_key, &cert)` builds a `Pool` over the share's nodes
  (failover in order, no roster discovery) presenting the guest credential; refusals come back
  as `RemoteError::Refused` (`not-shared`, `guest-revoked`, or whatever the policy says).
- `testing`: `ScriptedModel`, `ScriptedApprover` and `FnTool` for downstream tests.

Migrating from 0.4: `Message::content` is a `Content`, not a `String`. Constructors take
`impl Into<Content>`, so `Message::user("hi")` is unchanged; read text with `m.text()` or
`m.content.text()`, and build parts with `ContentPart`. `AgentSession::run` takes
`impl Into<Content>`.

Migrating from 0.3: implement `InferHost::authorize` (for Weirdnet, `serve::RosterAuth`), add the
`caller` argument to `InferHost::open` and `infer::serve`, and add wildcard arms when matching
public enums (`AgentEvent::ReasoningDelta` is new).

Inference (`weirdnet-model`) and MCP client transports (`weirdnet-mcp`) are separate; the core
only defines the traits and protocols they plug into, and only the `pool`, `serve` and `jobs`
features depend on `weirdnet-net` and `weirdnet-sync` (0.5.2 to 0.8; `jobs` needs 0.8.2).

## License

BSD-3-Clause.
