# open-bsp-whatsmeow

Self-hosted WhatsApp Web bridge for [OpenBSP](https://github.com/matiasbattocchia/open-bsp-api)
(`whatsapp-web` service). A thin, stateless wrapper around
[whatsmeow](https://github.com/tulir/whatsmeow) that adapts to OpenBSP's
native connector contract — the bridge speaks OpenBSP's own message format,
not the other way around.

> **Unofficial WhatsApp.** This uses the WhatsApp Web multidevice protocol,
> not the Cloud API: pairing via QR/code, ban risk applies, no templates and
> no business features. See open-bsp-api's `MIGRATING_FROM_WHATSAPP_WEB_JS.md`
> for the trade-offs.

## Architecture

```
                    ┌────────────── OpenBSP (Supabase) ──────────────┐
open-bsp-whatsmeow ─►  whatsapp-web-webhook     (inbound messages)   │
   (this, Go)      ◄─  whatsapp-web-dispatcher  (outbound, /dispatch)│
                   ◄─► whatsapp-web-management  (pairing, lifecycle) │
                    │  Postgres: lends the `whatsmeow` schema        │
                    └────────────────────────────────────────────────┘
```

- **Stateless container** — sessions (Signal keys, device state) live in the
  database `DATABASE_URL` points at: the `whatsmeow` schema of a Postgres
  (OpenBSP never reads that schema), or an embedded SQLite file when there is
  no database to lend. Either way the container is disposable —
  kill/update/restart it freely; the state is not in it.
- **Inbound traffic outlives a failed post** — WhatsApp has the message acked
  before the bridge sees it, so all of it is written to the same database
  first, and kept until the consumer has it or the session's window ends (12
  hours unless it or `WINDOW_HOURS` says otherwise), which a `gap` word says. A
  restart loses none of it. How it is delivered is the consumer's contract:
  - **Contract 2** keeps one stream per session, in order, which the consumer
    pulls or the bridge posts to it. Only an acknowledgement or the window takes
    anything out of it ([The stream](#the-stream)).
  - **Contract 1's push** (OpenBSP) keeps each batch in `bridge_outbox`. A lane
    per session posts them oldest first, one at a time, retrying an outage or a
    5xx on a 1 s → 1 min ladder for the window, a 500 for 5 minutes, while those
    behind it go on; a 4xx is the receiver's final answer and is dropped, except
    408 and 429. What an outage held comes in its order once the receiver takes a
    batch again, and one it never takes goes after the others. A batch has 30
    seconds to be answered, and says at most 500 things (messages, names, each
    reader's receipt for each message) in 1 MB.
- **A file stays on WhatsApp's servers until it is asked for** — of one in a
  stream the bridge keeps where it is, the key that opens it and what its sender
  says of it, and downloads it on the consumer's `GET`: no file goes through the
  database. WhatsApp usually signs a file's link for some 30 days from its message,
  and an item waits a week at most, unless `WINDOW_MAX_HOURS` says otherwise.
  Contract 1's push takes each file as its message comes.
- **Files fit in memory** — a file is held whole while it is handled, so the
  ones handled at once, over every session, have room for 364 MB, each counted
  twice, and one that does not fit waits. The files carried (sent, or handed to
  contract 1's receiver) and the ones a consumer reads (`GET /media`) have their
  own, and in either the files up to 4 MB and the larger ones do: a file waits
  for its own kind alone, in the order they came. Under a memory limit, give the
  bridge 1 GB: with all of it taken the process peaks under 900 MB. A post of a
  stream is held besides until it is answered, some 5 MB for one of 2 MB and 40
  to 60 for the largest, of 16 MB: a receiver that hangs holds one for each of its
  sessions, 15 minutes at a time.
- **A file has a limit** — 50 MB in a stream, 100 MB for contract 1's push. One
  its sender declares over it is not downloaded, and none is read past it
  whatever it declared: a stream's answers `413`. One that failed or stopped the
  process five times, as it was read, answers `404 gone`. Under contract 1 the
  message of one too large, or that stopped the process three times, arrives as a
  `media_placeholder` with the reason.
- **A file that stops moving is let go** — a server of WhatsApp's that sends
  nothing for 20 seconds is left for the next one. A download that stalls answers
  `503` to whoever asked for the file, who asks again, and one still coming after 15
  minutes is given up: `404 gone`. Contract 1's is tried five times over some seven
  minutes, then its message arrives as a `media_placeholder`, as does one still
  coming after 15 minutes. What the session hears meanwhile waits behind it, in its
  order; no other session's does. A consumer that reads nothing of a file for 10 seconds is
  let go, and so is contract 1's receiver when it takes nothing for 30. A receiver
  that is slow and takes the file has up to 5 minutes for it. One receiver has half
  the room at most, so beside a slow one the others' files up to 50 MB go on, until
  one over 50 MB is next: it may not fit before the slow receiver is through, and
  every file over 4 MB handed over or sent waits behind it, as they do behind two
  slow receivers with 100 MB each. Messages, smaller files and the ones a consumer
  asks for go on.
- **A stop lets what is under way end** — on SIGTERM the bridge takes no more
  calls, lets those it has finish for 10 seconds, saves the session whose code was
  just scanned, closes each session's link and writes `disconnected` in its stream,
  which its consumer hears once the bridge is back, and ends its posts and its
  logouts within 10 seconds more. Give it 30 before killing it (Docker gives 10
  unless told otherwise). One that is killed loses nothing it had written; a send
  under way is left unsure, and a code scanned at that very moment pairs nothing:
  the next start logs its device out, as it does any whose logout did not end.
- **No Supabase credentials** — the bridge only holds the shared
  `BRIDGE_TOKEN` and talks to the three edge functions over HTTP.
- **One replica by design** — a WhatsApp session is a single WebSocket, so before it
  opens any the bridge takes an exclusive hold on its store and keeps it for its
  life: a lock file beside SQLite (`<file>.lock`, which stays), a session's advisory
  lock on Postgres. A second process waits until the first lets go, which it does as
  it stops: on SQLite it listens on nothing meanwhile, and on Postgres it answers
  `503 standby`, for 10 seconds more if the first was killed or lost its connection.
  A bridge that loses its hold, as when Postgres fails over, ends at once with exit
  code 1, so on Postgres its container has to restart by itself. And there a health
  check over HTTP that the new container has to pass before the old one is stopped
  blocks the deploy, since the one that waits answers `503`: check that its port takes
  a TCP connection. On SQLite it takes none, so there the old one is stopped first.
- **It never waits without limit for its database** — what the bridge asked of Postgres
  has failed once nothing has come back for 5 minutes. The answer may be lost for good,
  behind a pooler most of all, while every connection looks in order. At the start that
  ends the bridge with exit code 1 and says why, and whatever runs it has to start it
  again; later it is an error like any other of the store's. An answer that keeps coming
  is never cut, however long it is, nor a connection nobody uses. But **a single
  statement that takes over 5 minutes is cut**, and at a start each time: a migration that
  may take as long goes in smaller steps.
- **Posts everything** — what the account sends from its phone becomes outgoing rows.
  What the bridge sends does not come back, only its statuses do: WhatsApp returns nothing
  to the device that sent it. That is certain of a direct chat, where the library encrypts
  nothing for its own device; of a group it is how WhatsApp is known to behave, and
  neither was tried with a real number. The dispatch's answer has the message's
  `external_id` and `timestamp`.

## Configuration

| Env             | Required | Description                                             |
| --------------- | -------- | ------------------------------------------------------- |
| `DATABASE_URL`  | yes      | Database DSN; the engine follows the scheme. `postgres://…` — `search_path=whatsmeow` and `default_query_exec_mode=simple_protocol` appended if absent, and 30 seconds for each address it names to open a connection (`connect_timeout`, in seconds, says another time); connect directly, or through a pooler in session mode: behind one in transaction mode no lock on the store holds, and the bridge says so and does not start. `file:…` / `sqlite:…` — embedded SQLite, no server to run; `foreign_keys`, `journal_mode=WAL` and `busy_timeout` pragmas appended if absent. Put the file on a persistent volume: it holds the session. The bridge keeps it, and what SQLite writes beside it, readable by its own user only, whatever the umask, one an earlier version made too |
| `OPENBSP_URL`   | no       | Where a session paired under contract 1 delivers when its pairing named no `webhook_url`, e.g. `http://kong:8000/functions/v1`. Unset ⇒ every such pairing must name one. Contract 2's push always names its own, and a pull pairing names none |
| `BRIDGE_TOKEN`  | yes      | Shared bearer token (must match `WHATSAPP_WEB_TOKEN` in OpenBSP), both ways: the bridge posts with it, and every call to the bridge, the reads of a stream and its files included, carries it |
| `LISTEN_ADDR`   | no       | Default `:$PORT` (PaaS convention) or `127.0.0.1:8081`. `unix:<path>` listens on a Unix socket that only the bridge's own user may open; a live bridge already on the path is refused |
| `EXIT_WITH_STDIN` | no     | Set: the bridge exits when its stdin closes, so a parent that holds the other end takes it along when it goes, however it goes |
| `LOG_LEVEL`     | no       | Default `INFO`. Levels are colored on a terminal unless `NO_COLOR` is set |
| `HISTORY_MAX_MB` | no      | The largest history sync the bridge imports, in MB as it inflates. Default `128`. What one takes in memory is many times that. See [History and memory](#history-and-memory) |
| `WINDOW_HOURS`  | no       | How long an item stays owed, pulled or posted, for a session that asks no `window_hours` of its own. Default `12`, v0.3.0's. Past it the item is dropped and a `gap` word says so |
| `WINDOW_MAX_HOURS` | no    | The longest window a session may ask; more is `422 invalid`. Default `168` (a week), and never shorter than `WINDOW_HOURS`. WhatsApp usually serves a file for some 30 days from its message, so with more than `720` one may be gone before its item is read |
| `DEVICE_NAME`   | no       | The name the phone lists the bridge under in Linked devices. Default `OpenBSP`. Fixed at pairing: a device already linked keeps its name |
| `SEALER`        | no       | What seals each session's long-term keys: `kms`, `file`, or unset for none, as before. See [Sealing](#sealing) |
| `SEALER_KMS_KEY` | with `kms` | The Cloud KMS key's resource name, `projects/<p>/locations/<l>/keyRings/<r>/cryptoKeys/<k>`. The process calls it with its application default credentials, which must be allowed to encrypt and decrypt with it |
| `SEALER_KEY_FILE` | with `file` | A file holding a 32-byte key: raw, 64 hex digits or base64 (`openssl rand -base64 32`). Keep it off the disk the store is on |

OpenBSP side (`supabase/functions/.env`): set `WHATSAPP_WEB_URL` to this
service's base URL and `WHATSAPP_WEB_TOKEN` to the same token.

### History and memory

The phone sends the history a pairing asks for in syncs, compressed, and the
bridge reads each of them whole. For each MB a sync inflates to, that takes the
process some 45 MB when its messages are a few words long, 25 when they are a
hundred characters and 7 when they are a thousand. The syncs imported at once,
over every session, add up to 32 MB or to `HISTORY_MAX_MB` when that is less, and
a larger one is imported alone. So the default asks for 6 GB at the very worst,
on top of what files take.

- **Under a memory limit, set `GOMEMLIMIT`** to about 85% of it (`850MiB` for
  1 GB). Go reads it itself, and gives memory back sooner as it nears: under 1 GB
  a sync of 24 MB of short messages stops the process without it, and one of 32
  is imported with it, more slowly.
- **`HISTORY_MAX_MB` refuses what does not fit**: under 1 GB, 16 is imported when
  no files are being handled, with or without `GOMEMLIMIT`. With every file the
  bridge has room for, 8 is, and only with it.
- **A sync that is refused, or that stops the process, is let go after five
  tries** with a `gap` of cause `intake`, and the bridge goes on with the next.
  Its messages are lost: the gap says from when to when, in any chat, and
  `POST …/history` asks the phone for a chat's again, as far as it answers. So is
  what else the sync carried: people's names, which phone number is behind which
  LID, and the secrets that open later votes and edits of its messages.

### Sealing

A session is its device's long-term keys: the noise key, the identity key, the
signed pre-key and the adv secret. With `SEALER` set, the bridge seals them,
each bound to its session, `<owner>/<address>`, and keeps the sealed copy in
`bridge_sealed_keys`; the device's row in `whatsmeow_device` holds zeros in their
place. Signal sessions, pre-keys, app-state keys and the stream, the keys of the files
it names among it, are not sealed: they rely on the disk's own encryption.

- `kms`: Cloud KMS encrypts and decrypts, with the session as additional
  authenticated data. The pod needs a Google identity allowed to use the key
  (`roles/cloudkms.cryptoKeyEncrypterDecrypter` on it), on GKE through workload
  identity.
- `file`: AES-256-GCM under the key in `SEALER_KEY_FILE`.
- **Turned on for a store that has sessions,** the next start seals the keys it
  finds. Those the sealer fails to seal stay in the clear, working, until the
  start after. A database that fails to keep what was sealed ends the start, and
  the next one goes on from what it finds.
- **Keys that do not open are never used.** A session whose keys the sealer
  cannot open (the key file missing, the KMS refusing, `SEALER` removed while
  keys are sealed), or the database cannot read, is not connected: its state is
  `locked`, its consumer hears `disconnected` with `cause: "keys_unavailable"`
  once, its calls that need the keys answer `503 keys_unavailable` (its stream,
  rule and window work as ever), and the bridge tries again every 5 minutes. It
  is never logged out, and its keys are never replaced. The other sessions go on.
- **To remove a sealer,** stop the bridge, run `bridge unseal` (the binary's
  one subcommand) with the same `DATABASE_URL` and `SEALER*`, which writes the
  keys back in the clear, then start without `SEALER`. It exits 1, and keeps
  sealed, any device whose keys do not open.
- **A locked session paired again** by its owner is replaced as any pairing
  again is. Its device cannot be logged out without its keys, so the bridge
  forgets it alone, and the phone lists it until WhatsApp retires it or the
  person removes it.

## Upgrading to v0.7.0

v0.7.0 opens a v0.6.0 store as it is, sealed or not, and every session goes on from
where it was; there is no step to run. It serves contract 2.2, as v0.6.0 does.

**A stream's files are downloaded when they are asked for**, `media.fetch: "lazy"`
([Media](API.md#media)), where v0.6.0 downloaded each as its message came and kept its
bytes in the database. For a consumer that reads a stream:

- **A `GET` of a file waits for WhatsApp's servers**, and its first byte comes once the
  last one is downloaded. It answers within 90 seconds: a file that takes longer is a
  `503 upstream`, its download goes on, and whoever asks again has it.
- **It may be refused for now**, with `503 not_connected`, `upstream` or
  `keys_unavailable`, or `429`: ask again before acknowledging its item. `404 gone` is for
  good, what a file answers from its fifth try that fails on, and a session that ends takes
  with it the files nobody read.
- **A profile's picture that cannot be had now is `404 gone`**, within 15 seconds since
  v0.7.1: go on without it.
- **A file over 50 MB arrives as a `file`**, where it was a `media_placeholder`, and
  asking for it answers `413 too_large`. So does one that WhatsApp's servers no longer
  have, which answers `404 gone`.
- **A file's `size` is the one its sender declared**, and no longer the one downloaded.

**The files v0.6.0 kept are answered from the database**, as before, until their items
are acknowledged or their window ends, their session ended or not.

Under contract 1's push nothing changes.

## Going back from v0.7.0 to v0.6.0

Stop one and start the other: v0.6.0 opens the store as it is, sealed or not, no number
is paired again, and v0.7.0 takes the store up again later. Meanwhile:

- **A file that came through v0.7.0 and that nobody read yet answers `500`**: v0.6.0
  looks for its bytes and there are none. It is not lost, and v0.7.0 serves it once it
  is back; but a consumer that goes no further without it waits there until then, or
  until its window ends. So go back once the streams are read, or give those files up,
  with the bridge stopped, and each is `404 gone`:

  ```sql
  delete from bridge_stream_media where data is null; -- on Postgres, in the schema whatsmeow
  ```

- **To go back to v0.4.0 or before, always delete them**: those versions answer such a
  file as an empty one, with a `200`.

## Upgrading to v0.6.0

v0.6.0 opens a v0.5.0 store as it is, sealed or not, and every session goes on from
where it was. It serves contract 2.2, whose additions API.md lists
([Since 2.1](API.md#since-21)).

**On Postgres, look at `DATABASE_URL` first.** The bridge holds its store with a lock
that belongs to one connection, so it has to connect directly, or through a pooler in
session mode. Hosted Supabase's pooler has that on port 5432; this README named 6543
before, which is transaction mode, and behind it v0.6.0 does not start: it says why and
ends with exit code 1. Change the address before you upgrade. v0.5.0 runs on either.

v0.5.0 takes no such lock, so stop it before v0.6.0 starts: beside each other they take
each other's place in every session, as two of v0.5.0 did. And what v0.5.0 still writes
for a session of contract 1 once v0.6.0 has started may wait for v0.6.0's next start to
be posted.

**A number paired under contract 1 moves to contract 2 with no pairing**: `PATCH
/sessions/{session}` with `delivery: "push"` and the `webhook_url` its stream is posted
to, or with `delivery: "pull"`. What it was owed until then still goes to the old
address, as contract 1 posts it, and neither address hears that the number came or went.
The answer comes once the message being handed over is written, so a large file on its
way to the old address holds it back. A number whose call was given up on moves all the
same, and the call may be made again.

**A session says when it was paired**, in `paired_at`, and `null` when a version before
this one paired it.

**An account makes channels once its owner has accepted WhatsApp's terms for them**, on
the phone. Until then WhatsApp refuses to make one, and the answer is its refusal: the
bridge accepts nothing in the owner's name.

**`HISTORY_DAYS` is read no more**, and does no harm where it is still set. A pairing
says its own range, in `history_since` or `no_history`, and one that says neither asks
for 60 days.

## Going back from v0.6.0 to v0.5.0

Stop one and start the other: v0.5.0 opens the store as it is, sealed or not, no number
is paired again, and v0.6.0 takes the store up again later. Meanwhile:

- **A number that was moved stays moved**, to its stream and to the address it named
  last. What its old address was still owed is posted there.
- **A post holds 20 items** whatever the session's `limit` says, which v0.6.0 finds as it
  was, for a number paired again there too. A consumer that asked for fewer because it can
  take no more is better off pulling meanwhile.
- **A number paired there says `paired_at: null`**, in v0.6.0 too.
- **On Postgres nothing keeps two processes apart**: stop v0.6.0 first.

## Upgrading to v0.5.0

v0.5.0 opens a v0.4.1 store as it is, sealed or not, and every session goes on
from where it was; there is no step to run. It serves contract 2.1, whose additions
API.md lists ([Since 2.0](API.md#since-20)).

**For a consumer of contract 2:**

- **A send whose outcome nobody knows answers `504 unconfirmed`**, where it was a
  `503` that said `sent: false`. Send it again under the same `Idempotency-Key`.
- **Push is the stream, posted**: to the `webhook_url` itself, what a pull would
  answer, acknowledged by a `2xx` ([Push](API.md#push)). A number that v0.4 paired
  with `delivery: "push"` is delivered as before until it is paired again.
- **A rule that names what no chat can match is `422 invalid`**, where it was taken:
  what is neither a number, a JID nor `self`.
- **A stop writes `disconnected` in the stream**, which is read or posted once the
  bridge is back, before its `connected`. While the bridge is down its calls fail, and
  that is what says so.

**For a consumer of contract 1,** such as OpenBSP, its routes, its errors and the
way it is posted to are v0.4.1's.

**What either is told** changes in this:

- **All that WhatsApp's queue brings after an outage comes together**, where the edits,
  deletions, receipts, room lines, typing and `chat_seen` among it were sent at once
  and could come before the message they speak of. The names that came with those
  messages come too, which were lost.
- **So one batch may hold several lines of one thing**: a message's `delivered` and
  its `read`, a group message's readers one by one, a person's name and their
  profile. Merge each into what you keep key by key, as deep as it goes, and never in
  place of the one before.
- **No batch is larger than 500 things in 1 MB**, a thing being a message, a name or one
  reader's receipt for one message. v0.4.1 posted the queue's messages as one batch,
  however many: a receiver that could not get through it in 30 seconds was posted it
  again until the window ended, and one that answered `500` for 5 minutes lost all of
  it. A longer queue now comes as several batches, its messages first, and one that
  fails costs itself alone. An ordinary one comes in one, as before.
- **Contract 1's push takes every 5xx for "later"** and posts the batch again until the
  window ends, a `500` for 5 minutes as before. The ones it did not know dropped the
  batch at once: a `546` among them, which is Supabase's for a function past its CPU or
  its memory.
- **A picture, a video, a document or a place with a bot's buttons under it comes as
  itself**, the choices on its content's `interactive`. Before, the buttons came alone
  and the picture was lost.
- **A pairing that answered `error` stays failed**: a code scanned after it links no
  device. It could turn out `paired` a moment later.
- New fields, which a consumer that does not know them passes over: `by` on a
  status, `conversation_name` on an edit, `voice`, `round` and `animation` on a file,
  `size` on a `media_placeholder`'s file, as its sender declared it, `phone` on a
  session and a pairing, `left_out` on a send's answer.
- **A button that only WhatsApp's app can follow is one of `links`**, with an `action`
  and neither a `url` nor a `phone`. Such a button was left out.
- A send to a number written with a `+` is answered with `conversation_address`, the
  chat it went to, as one written another way than WhatsApp files it was.
- A `media_url` that is not `http` or `https` is a `422`, where it was a `503` tried
  again for ever; a request's body over 4 MB is a `413`; and a person may be written
  `+<E.164>`.

**Before the upgrade, ask again for the sends whose answer never came** and whose
content carries `quote`, `interactive`, `voice`, `round` or `animation`. v0.4.1 did not
read those, so the body it kept beside the key is another one to v0.5.0, which answers
`422 key_reused` under it for 24 hours after it was sent. Any other send is known to
both.

**A stop takes up to 20 seconds** when something is under way (above). On SQLite a
second process waits until the first has stopped, and the first start writes
`<file>.lock` beside the store and takes the other users' rights off its files. One
run by another user than the store's own may not: it says so in the log, and starts.

## Going back from v0.5.0 to v0.4.1

Stop one and start the other: v0.4.1 opens the store as it is, sealed or not, no
number is paired again, and v0.5.0 takes the store up again later. Meanwhile:

- **A session whose stream v0.5.0 posts is not posted to.** v0.4.1 takes it for one
  that pulls, and keeps what happens in its stream for as long as its window. It may be
  pulled, or v0.5.0 posts it once it is back.
- **A send that carried `engaged_until`** through v0.5.0, or whose content carried
  `quote`, `interactive`, `voice`, `round` or `animation`, sent again under its key,
  answers `422 key_reused` for 24 hours after it was sent, so ask again for those whose
  answer never came before going back.
- **A device whose logout did not end** stays linked until v0.5.0 is back, which ends
  it.
- **`self` in a rule names no chat**: write the account's number beside it.
- **When v0.5.0 was stopped in the middle of WhatsApp's queue**, the messages it held
  come, and the edits and receipts beside them do not. So go back once the sessions are
  connected and quiet.
- **On SQLite the store's files stay readable by their own user alone**, which a backup
  run by another one has to know.

## Upgrading from v0.3.0

- **The store migrates on its first open.** v0.4.0 moves each session's rows
  under its new key, `<address>@<owner>` (the owner being the
  `organization_id` it was paired with), and adds its own tables; there is no
  step to run, and a consumer reads on from the cursor it holds. The move runs
  once.
- **Going back to v0.3.0 takes a copy of the store for a session that pulls, and
  for no other.** v0.3.0 does not read the moved items back, and those it writes
  stay under the bare number, where a later version only logs them: what was owed
  to a consumer that pulls comes back with the copy taken before the upgrade.
  Where every session pushes under contract 1, start v0.3.0 on the store as it
  is, once `bridge unseal` has run if it is sealed: it posts what is owed, as a
  later version does with what v0.3.0 leaves. A copy put back would be worse
  there, since it takes every session's Signal keys back to the day it was made.
- **A v0.2.1 store opens the same way**, with no version between: its sessions go
  on with no pairing, and the batches it still owed are posted, those of a number
  that logged out too. Stop it once the sessions are connected and quiet: it held
  WhatsApp's queue in memory for up to 90 seconds, and a stop then loses it. It
  only pushes, so going back to it from v0.5.0 needs no copy: it opens the store
  and posts what is owed. Go back when all is quiet too, since what v0.5.0 held of
  the queue waits for its return, and run `bridge unseal` first if the store is
  sealed.
- **Contract 1 consumers are unaffected.** A consumer that sends no
  `Bridge-Contract: 2`, such as OpenBSP or a v0.3.0 pull client, gets v0.3.0's
  routes, fields, plain-text errors and `503` for a rate limit, and the
  12-hour window unless `WINDOW_HOURS` says otherwise. What contract 2 adds
  (`session`, `chat_seen`, `gap`, `history_done`) rides along, and it ignores
  what it does not know.
- **Move to contract 2 before a second owner pairs a number.** Contract 1 names
  a session by its number alone. Once two owners pair one number, those routes
  answer `409 ambiguous_session` for it; contract 2's `<address>@<owner>` names
  either.
- **To seal an existing store,** set `SEALER` and its key and restart: the
  start seals the keys of every session it finds, and dials them as before.
  From then on the sessions need the key: keep it, off the store's disk.
  Without it they are locked, never lost ([Sealing](#sealing)).

## Going back from v0.4.1 to v0.4.0

The store is v0.4.0's either way, sealed or not: stop one and start the other. A
file sent with an `Idempotency-Key` through v0.4.1 is known to v0.4.0 as another
body: sent again under the same key it answers `422 key_reused`, for 24 hours
after it was sent. So ask again for a file whose answer never came, or was a `503`,
before going back. Texts, and the files v0.4.0 sent itself, are known to both.

## Deployment

The reference deployment runs a release's image on a small VM with Docker, at
`https://whatsmeow.openbsp.dev` ([Deploying to a VM](#deploying-to-a-vm)); the
OpenBSP edge functions reach it via the `WHATSAPP_WEB_URL` /
`WHATSAPP_WEB_TOKEN` secrets. On hosted Supabase, point `DATABASE_URL` at
the database itself, or at Supavisor in session mode (port 5432): behind its
transaction mode (6543) the bridge does not start. It keeps up to six connections.

Each release carries a static binary per platform, `bridge-<os>-<arch>` for
`linux` and `darwin` on `amd64` and `arm64`, with `SHA256SUMS` beside them. It
needs nothing installed, and with `DATABASE_URL=file:…` its whole store is one
file:

```bash
base=https://github.com/matiasbattocchia/open-bsp-whatsmeow/releases/latest/download
curl -fL -O "$base/bridge-linux-amd64" -O "$base/SHA256SUMS"
sha256sum --check --ignore-missing SHA256SUMS
chmod +x bridge-linux-amd64
DATABASE_URL=file:whatsmeow.db BRIDGE_TOKEN=change-me ./bridge-linux-amd64
```

Each release is also an image, `ghcr.io/matiasbattocchia/open-bsp-whatsmeow:<tag>`
(for example `:v0.5.0`), built from the Dockerfile for `linux/amd64` and
`linux/arm64`; pin it by its digest to run exactly what was released.

Self-hosters can use docker-compose, building from source as below, or with
`image:` set to a release's image in place of `build:`:

```yaml
services:
  whatsmeow-bridge:
    build: https://github.com/matiasbattocchia/open-bsp-whatsmeow.git
    environment:
      DATABASE_URL: postgres://postgres:postgres@db:5432/postgres
      # …or, with no Postgres to lend — the file is the session, so it must
      # outlive the container:
      # DATABASE_URL: file:/data/whatsmeow.db
      OPENBSP_URL: http://kong:8000/functions/v1
      BRIDGE_TOKEN: change-me
    # volumes: ["whatsmeow-data:/data"]
    ports: ["8081:8081"]
    stop_grace_period: 30s
```

### Deploying to a VM

A release runs on the VM by itself as soon as it is out, one with a suffix
(`v0.6.0-rc1`) aside: the `deploy` Action sees to it
(`.github/workflows/deploy.yml`). By hand, any release, an older one to go back:

```bash
gh workflow run deploy.yml -f tag=v0.5.0
```

The Action opens an SSH connection whose key can do one thing there: run
`deploy/deploy.sh` with a version. It pulls the image, stops the bridge that runs,
since two at once take each other's place in every session, and starts the new one.
One that does not come up is taken away and the one before it runs again. The bridge
is down for some seconds: WhatsApp keeps what arrives meanwhile, and OpenBSP sends
again what it could not hand over.

To set a VM up, with Docker on it:

1. Write the bridge's settings in `/opt/whatsmeow/bridge.env`, `NAME=value` a line,
   readable by root alone (`chmod 600`): `DATABASE_URL`, `BRIDGE_TOKEN`,
   `OPENBSP_URL` and `PORT` (`8080`).
2. Install the script: `sudo install -m 755 deploy.sh /opt/whatsmeow/deploy`, and again
   when it changes, since no release does. It runs the bridge on `127.0.0.1:8080`; a
   tunnel or a proxy takes it from there.
3. Make a key for it, `ssh-keygen -t ed25519 -N '' -f deploy_key`, and allow it that
   script alone, in the `~/.ssh/authorized_keys` of a user who may `sudo`:

   ```
   restrict,command="sudo /opt/whatsmeow/deploy \"$SSH_ORIGINAL_COMMAND\"" ssh-ed25519 AAAA…
   ```

4. In the repo's `production` environment, allow the branch `main` alone, and set the
   secrets `VM_HOST`, `VM_USER`, `VM_DEPLOY_KEY` (the private key) and `VM_HOST_KEY`
   (the VM's `/etc/ssh/ssh_host_ed25519_key.pub`).

To [seal](#sealing) the sessions' keys there, turn it on **with the release that already
runs, never together with a new one**. When a new one fails, the script runs the
container before it again, and one that has no sealer finds every session locked.

1. Make a key that root alone reads, and keep a copy off the machine: without it every
   number has to be paired again.

   ```bash
   sudo sh -c 'umask 377 && openssl rand -base64 32 > /opt/whatsmeow/sealer.key'
   ```

2. Add `SEALER=file` and `SEALER_KEY_FILE=/opt/whatsmeow/sealer.key` to the settings. The
   script gives the container that file, read-only and at the same path, and changes
   nothing when it is not there.
3. The script leaves a release that already runs as it is, so its container is set aside
   first:

   ```bash
   sudo docker stop -t 30 whatsmeow-bridge
   sudo docker rename whatsmeow-bridge whatsmeow-bridge-clear
   sudo /opt/whatsmeow/deploy v0.5.0
   ```

   The log says `Sealed the keys of` once for each session. One the sealer fails at works
   in the clear, and the next start tries again; when it is the database that fails, the
   start ends. Once all are sealed, remove the container set aside, which would find them
   locked: `sudo docker rm whatsmeow-bridge-clear`.

To go back, or when that start failed, in the middle of sealing too: with the bridge
stopped, write the keys back in the clear, take the two settings out, and start the
container set aside under its old name.

```bash
sudo docker run --rm --env-file /opt/whatsmeow/bridge.env \
  --mount type=bind,src=/opt/whatsmeow/sealer.key,dst=/opt/whatsmeow/sealer.key,readonly \
  ghcr.io/matiasbattocchia/open-bsp-whatsmeow:v0.5.0 unseal
```

## HTTP API (server-to-server only, bearer `BRIDGE_TOKEN`)

The bridge's HTTP API is [API.md](API.md), bridge contract 2, which it shares
with open-bsp-gotd, its Telegram twin: sessions keyed by owner and account, the
stream, pulled or posted, its filter, `chat_seen`, the read family, gaps,
idempotent sends and the capabilities (`GET /capabilities`) that say where the two
platforms differ.
It also serves contract 1, what v0.3.0 served, unchanged for a consumer that
does not send `Bridge-Contract: 2`: the routes below. They name a session by
its number, `{address}`, which keeps working while one owner holds the number
and answers `409` once two do; contract 2's `<address>@<owner>` names either.
What follows is what is WhatsApp's own in them.

- `POST /dispatch` — called by `whatsapp-web-dispatcher`;
  `{type: "message"|"status", record, media_url?}` → `{external_id, status,
  timestamp, conversation_address?, left_out?}`. 4xx = permanent failure, 5xx =
  transient (retried by OpenBSP's cron). `timestamp` is WhatsApp's, and `left_out`
  what of the content did not go. A message goes to the user as WhatsApp files them: a
  number written another way (a Brazilian mobile with the 9 an older user goes
  without) is asked once, and the answer's `conversation_address` names
  WhatsApp's number, which everything the user sends later comes from. A read
  or typing goes there too.
  `{type: "contact", record, contact: {name, remove}}` writes the address
  book: the record's `conversation_address` is the person, `name` what they
  are saved as (empty ⇒ the name the wire knows them by), `remove` takes the
  entry out. Answers `{status: "sent", name}` once WhatsApp has the patch —
  the name it carried, so a nameless save says what it settled on. The book
  itself stays WhatsApp's: what the consumer sees of it is `sender_saved` on
  every later message from that person.
- `POST /sessions` — `{organization_id, phone_number?, agent_id?, webhook_url?,
  delivery?, history_since?, no_history?}` (`owner`, contract 2's name for
  `organization_id`, wins when both come) →
  `{session_id, status: "pending", qr_code?}` or `{..., pairing_code?}`.
  `webhook_url` is where THIS session's traffic (webhook batches, media
  uploads, session events, relative `media_url` fetches) goes, kept with its
  mapping; absent ⇒ `OPENBSP_URL`. One bridge can serve many consumers. With
  `Bridge-Contract: 2` it is the address the session's stream is posted to
  instead, as written, and is required.
  `delivery: "pull"` posts nothing: the traffic waits in the bridge for its
  consumer to read (below), and the pairing names no `webhook_url`. Absent or
  `"push"`, it is posted. The choice is kept with the mapping.
  `history_since` (RFC 3339) asks the phone for the history from then on, the
  whole days back to it, and no message older is posted: a consumer that
  already holds the number up to some moment asks for what it is missing.
  `no_history` asks for none, and nothing of the history sync is posted, its
  contact names included. Neither ⇒ a full sync of 60 days. The phone
  hears the ask at pairing only; a session a restart brings back posts
  whatever history still comes.
  An owner pairing a number it already holds replaces that session once the
  new device is paired, as [API.md](API.md#pairing-an-account-again) says; what
  the bridge keeps for the session goes, as at a logout, and the batches the
  old session's outbox holds still go to its own receiver. Another owner's
  pairing of the number is a session of its own, with its own linked device
  and stream, and touches nothing of the first.
- `GET /sessions/pending/{session_id}` — poll during pairing (QR codes
  rotate ~20s): `{session_id, status: pending|paired|error, qr_code?,
  pairing_code?, address?, reason?, error?}`; a failed pairing's `reason` is
  API.md's (`timeout`, `phone_invalid`, `banned`, `rejected`), WhatsApp's own
  words in `error`.
- `GET /sessions/{address}` — `{address, connected, logged_in}`, in contract
  2's shape, which carries them.
- `POST /sessions/{address}/pull`, `GET /sessions/{address}/media/{id}` — a
  session's stream and its media: [The stream](#the-stream).
- `GET /contacts/{address}?q=…` — the address book's read side:
  `{contacts: [{address, extra: {name}}]}`, the entries matching `q`. A name
  matches case-insensitively on a substring and digits match the address, so
  `+54 9 11 0000-4507` finds whoever wears that number. Only entries the
  ACCOUNT named are answered — the same ones `sender_saved` marks a message
  with — so somebody known to the wire by pushname alone is not in the book.
  `q` is required (422 without it) and 25 entries is the most one lookup
  answers: this is a lookup, not a dump.
- `GET /profiles/{address}/{peer}` — who a number reaches, before anyone
  writes to it: `{on_whatsapp, name?, profile?}`, `name` a business's verified
  name else the pushname the session holds. `profile` is read afresh and
  posted on the contacts feed too (below).
- `DELETE /sessions/{address}` — logout + delete device; 404 for a session
  the bridge does not hold (WhatsApp logged it out already, or it never paired).
  A logout, asked for or WhatsApp's, drops what the bridge keeps for the
  account (polls, choices, votes, profiles read) but what it still owes the
  consumer: its stream, or the outbox's batches.
- The groups, on the session `{address}`; `{group}` is the group's JID, the
  `conversation_address` its messages carry. Members are canonical phone
  digits both ways. Each call answers when WhatsApp has; the group stays
  WhatsApp's, and what the consumer sees of a change afterwards is the
  group's own line about it. WhatsApp's own refusals pass through as 4xx:
  403 when the account is no admin of the group, 404 for a group it is not
  in, 406 for a subject it will not take.
  - `GET /groups/{address}` — `{groups: [{address, name?, members?, admin?,
    announce, community?}]}`, every group the account is in, by name, as
    WhatsApp holds them now: what a consumer offers to choose among. `members`,
    `admin`, `announce` and `community` are what the group's messages carry as
    `conversation_members`, `conversation_admin`, `conversation_announce` and
    `conversation_community`. A community itself is no chat and is left out;
    its announcements group is listed. Direct chats are not: the bridge keeps
    no list of them.
  - `POST /groups/{address}` — `{name, members}` makes a group and answers
    it: `{address, name, members: [{address, name?, admin?}], not_added?}`.
    The group exists even when a seat could not be filled; `not_added`
    names each such person with WhatsApp's code (403: their settings keep
    strangers from adding them, an invite is the way in; 409: already in).
  - `GET /groups/{address}/{group}` — `{address, name, members}`, the group
    as WhatsApp holds it.
  - `PATCH /groups/{address}/{group}` — `{name}` sets the subject.
  - `DELETE /groups/{address}/{group}` — the account leaves.
  - `POST /groups/{address}/{group}/members` — `{members}` seats them; a
    seat the server would not fill fails the call (422) naming each.
  - `DELETE /groups/{address}/{group}/members` — `{members}` takes them
    out; somebody not in the group is a 404 before anything is sent.

## The stream

Under contract 2 everything that happens in a session is kept in the bridge's
database as one stream, in order: batches, the media they name, profile pictures,
the session's words. A consumer that accepts no connections (a pod in a cluster, an
agent in a sandbox) pairs with `delivery: "pull"` and reads it; to one that does
(`"push"`) the bridge posts the very same. A pull pairing of contract 1 has it too.

How it is read, posted and acknowledged, and how a medium's `uri` resolves, is
[API.md](API.md#delivery)'s Delivery and Media. What is WhatsApp's own:

- A file's `size` is the one its sender declared, and one of more than 50 MB arrives as
  any other: asking for it answers `413`. A picture goes with the profile that carries
  it, so a profile in a stream names its picture every time, and asking for it answers
  the one the person has by then, where contract 1's push reuses what the receiver kept.
- What WhatsApp kept while the bridge was away comes together, as one batch when it
  is at most 500 things (messages, receipts, names) and 1 MB, and as several of those
  when it is more.
- Pairing, `/dispatch` and the rest are the same however a session is delivered; but
  a relative `media_url` is resolved against contract 1's receiver alone, so with a
  stream it must be absolute.

## Status / TODO (v0)

What the bridge sends, and what each consumer does with it, is in
[CONTRACT.md](CONTRACT.md).

Working end to end:

- Text messages in/out (phone-sent messages become outgoing rows; bridge-sent ones
  do not come back)
- Media in/out (image, audio, video, document, sticker; a video note in is a
  video, an instant photo or video an image or a video; `voice`, `round` and
  `animation` on the file tell a voice note, a video note and a GIF). Inbound: a
  FilePart with the stream's `uri`, and `Download()` (fetch+decrypt) when it is asked
  for; under contract 1, `Download()` → the webhook's `/media` → FilePart with the
  `uri` it gives, and on failure the message is preserved with an error status.
  Outbound: GET the signed `media_url` from the dispatcher → `Upload()`
  (encrypt+push to WhatsApp CDN) → per-kind protobuf, enforcing WhatsApp's per-type
  size caps (oversize = permanent 422). An audio whose bytes are Ogg Opus goes out as
  a voice note, with its length.
- Reactions, locations, and contact cards (vCard) in/out — same DataPart
  shapes as the Cloud API service
- Polls and votes in — DataPart kind `poll` (`question`, `options`,
  `selectable_count`, 0 = any number) and `poll_vote` (`question`, `selected`,
  `re_message_id` the poll; each replaces the voter's last, empty =
  withdrawn). A vote reads only on a poll the bridge saw since the account
  paired: its choices are hashes, matched against the options kept in
  `bridge_polls`, which also keep an option added later. A vote on a poll it
  never saw is `unsupported` `pollUpdate`, its `re_message_id` the poll
- Orders in — DataPart kind `order`, the Cloud API's shape (`catalog_id`,
  `product_items` with `product_retailer_id`, `name`, `quantity`,
  `item_price`, `currency`; `text`, the buyer's note), its items fetched with
  the order's token
- Group invitations in — DataPart kind `group_invite` (`group`, `name`,
  `code`, `expires`), the caption as its text
- A bot's choices in, and presses out — reply buttons, lists, native-flow
  buttons and template quick replies read as DataPart kind `interactive` (the
  body as its text; `form`, `header`, `footer`, `button`, `options` each with
  `id` and `title`, and `links` for URL and call buttons and, with an `action`,
  the ones only WhatsApp's app can follow), kept in `bridge_interactive`. Choices
  under a picture, a video, a document or a place come on that part's
  `interactive`. A text whose `re_message_id` is one of them and that
  names an option by title or id goes out as the response that form expects
  (buttons, list, native-flow or template reply); naming none of its options
  is a 422 that lists them
- A message the bridge cannot read arrives as DataPart kind `unsupported`,
  `data.type` its kind (`placeholder`, `richResponse`, …) instead of being
  dropped. Whatever wraps a message — a spoiler, a status mention, a group's
  status — is taken off, and the message reads as what it wraps. A change to
  an earlier message the bridge cannot read is `unsupported` with
  `re_message_id` that message: `edit` for an edit (as the Cloud API sends
  one), `secretEncrypted` for anything else. A message that does not decrypt
  is asked again, of the sender and of the account's phone; one that has not
  come back after a minute is `unsupported` `undecryptable` under its own id,
  which its content replaces if it comes later (`viewOnce` at once for a
  view-once medium, and `senderDrop` for a message in a group whose chat is
  restricted: linked devices never get either)
- Replies (`re_message_id` ↔ quoted message) in/out; edits and revokes in
- Delivery/read/played receipts in; read receipts + typing indicators out
  (`MarkRead`, `SendChatPresence`)
- Typing in: each chat state the session hears is a `typing` entry of the
  batch (`conversation_address`, `sender_address`, `state` composing or
  paused, `media` audio while recording, `timestamp`), and a log line.
  WhatsApp tells only an online session who is typing: a message dispatch
  carrying `engaged_until` (RFC 3339) shows the session online until the
  latest such moment, then offline again. While online, the account's phone
  stops notifying new messages
- Contact pushnames, and profiles: the first time an account meets somebody
  (their message, or its own to them) it reads their profile — `about`,
  `verified_name`, `verified_level`, `picture_id`, `picture` (the thumbnail; under
  contract 1 stored through `/media` with `folder=pictures`, and fetched again only
  when `picture_id` changes), `lid`, `devices` (how many), `read_at`, each
  present, empty when WhatsApp says nothing — and posts
  it on the contacts feed as `extra.profile`; again when WhatsApp says the
  picture or the about of somebody it read changed, and whenever
  `GET /profiles` asks. Reads go out 20 people every 10 seconds, so a
  pairing's history does not burst. The account's own profile, in the same
  shape, goes to management as the `profile` session event: read when the
  session connects, daily since, and when WhatsApp says its picture or about
  changed
- QR + phone-code pairing with rotation polling, logout, session-death
  (`logged_out`, `cause: "unlinked"` with WhatsApp's `reason` code when it
  gives one) notification to management, and `temporary_ban`,
  `client_outdated` (WhatsApp refuses this whatsmeow) and `replaced` (another
  connection took the session over, said two minutes later so a deploy's
  overlap is not taken for one); and link state: `disconnected` when a
  socket drops, `connected` when whatsmeow has it back — a pairing's
  `connected` carries `extra.device` (and `device_jid`, contract 1's name for
  it), a reconnect's none
- An app-state collection that fails its checksum — the account's archive,
  mute, pin and label changes stop syncing — is fetched whole again, at most
  once an hour, and syncs from there

Parity notes vs the `whatsapp` (Cloud API) service:

- Templates are a Cloud API concept with no WhatsApp Web equivalent —
  template sends fail permanently (422) with an explicit error.
- External ids are `wmw.<own>.<chat>.<sender>.<id>`: the sender segment
  encodes direction (sender == own) and the group participant, so
  reactions and quotes reconstruct the full WhatsApp MessageKey with no
  OpenBSP lookup — including quotes in groups.
- WhatsApp Status (stories) is dropped: it is no conversation.
- A channel (newsletter, `<id>@newsletter`) the account owns or administers
  is a conversation at its JID, by the role whatsmeow reads off the channel's
  metadata. Its posts are the account's own, stamped with the session's
  number and an explicit `sent` status, and carry no reactions: followers are
  anonymous. A channel the account only follows is dropped, in live
  traffic, history and the rooms feed.
- A broadcast list is a conversation at its JID, `<id>@broadcast`, live and
  in history. A message somebody sent the account through their list keeps
  the list's address, with the author as `sender_address`; the phone shows it
  in the direct chat with them, and its `muted`/`archived` are that chat's.
- A group's message carries the group's facts: `conversation_members`, how
  many are in it; `conversation_admin`, true when the account is an admin or
  super-admin there; `conversation_announce`, true when only its admins may
  send, false when everyone may, and absent, as the others are, when the group
  could not be read; `conversation_community`, the name of the community it
  belongs to. They are read with the group's info, kept, and read again when
  WhatsApp announces a change to the group. Edits carry them too, and a
  group's line on the rooms feed carries them as `members`, `admin` and
  `community`, with `announce` when that is what changed.
- History media is imported as metadata only (old media is frequently gone
  from WhatsApp's CDN): FileParts without a URI render as unavailable
  attachments. History rows always carry explicit final statuses — never
  `pending`, which is OpenBSP's automation gate. A message's reactions come
  with it, each its own row as live.
- Bare digits are a phone number and nothing else. Whoever has no known number
  is addressed as their full JID wherever an address is canonical digits
  otherwise (conversation_address, sender_address, mentions, members, external
  id segments): a LID-only peer — one the store has no phone mapping for — as
  `<lid>@lid`, one of WhatsApp's own assistants as `<id>@bot`. A dispatch to
  such an address goes to it, and WhatsApp is not asked whether it is a number
  on it. Once a LID's mapping is known the same person reads as their phone
  number, which is a different address.

Also working: group subjects → conversation names (on first sight and on
renames), history sync import (messages + pushnames, chunked; a pairing asks
for the range its consumer names, else a full sync of 60 days), LID →
phone canonicalization for contact
addresses.

What a chat says about itself rather than in it rides the batch's `rooms`
feed, a group's or a direct chat's: `{address, name}` alone for the subject a
group is first seen with, and otherwise a line, with `timestamp`, `by` who did
it (canonical digits; absent when WhatsApp itself did, and on the account's own
`view`), and `name`, the room's name now. People are `[{address, name?}]`.

- A group's change, every field WhatsApp announced: `renamed: true` with the
  new `name` and `was`, the subject before, when the bridge knew it;
  `created: true` with the founding roster `joined`; `joined`/`left`
  (`reason: "invite"` for a join by the group's link, with no `by`);
  `promoted`/`demoted`; `description` (`""` deleted); `announce` (only admins
  send), `locked` (only admins edit the info), `disappearing` (seconds, 0 off),
  `approval` (joining needs an admin), `invite_link` (the link, reset);
  `deleted`, `suspended`, `unsuspended`; `linked`/`unlinked:
  [{address, name, type}]` (`parent_group`, `sub_group`, `sibling_group`);
  `picture: "set" | "removed"`; `unknown: [tag]`, a change whatsmeow could not
  read. The account's own arrival is one too: added to a group, it alone
  joined; a group made with it in, created, `by` its creator. So is a channel the
  account made, through the bridge or on its phone: created, `by` the account.
- A direct chat's `disappearing` timer, by whoever set it.
- `pinned`: a message pinned for everyone in the chat (`false`, unpinned),
  `message` its external id, `until` when the pin lapses, `by` who pinned it.
- `call: {state, kind, seconds}`: a call offered to the account is one line
  when it is over, `ended` (seconds from its answer), `missed` or `rejected`,
  or when another of the account's devices takes it, `answered`: WhatsApp says
  nothing more of that one here. A group call is `started` when it is offered.
- `view`, how the account's own app shows the chat, from app state:
  `archived`, `muted` (`until`, RFC 3339, unless it is for always), `pinned`,
  `read`, `cleared`, `deleted`, `blocked` (in the contact's direct chat),
  `locked`, `favorite`, `labels: {added, removed}` (a label's name once an edit
  has named it this process lifetime, else its id), `starred` (a message the
  account bookmarked, or no longer, `message` its external id). A chat's view at linking
  comes with the history import, one line per chat that has one.

Every line carries the chat's `muted`/`archived` marks, as a message does,
except the one that archives or mutes the chat or lifts it: that line is the
news of the silence.

## Development

```bash
go build ./...   # or: docker build .
go test ./...    # TEST_POSTGRES_URL=postgres://… runs the sealing tests on Postgres too
./dist.sh        # a release's binaries and SHA256SUMS, in dist/
```

A release is a tag: pushing `v<version>` runs the tests and publishes
`dist.sh`'s files as the GitHub release of that tag, then pushes the
Dockerfile's image of that tag to GHCR. The version a build says it is
(`GET /capabilities`' `bridge`) is `bridgeVersion` in `contract.go`, the same
in a binary, an image or a `go build`: set it before tagging, and a tag that
names another version publishes nothing.

## Credits

**Supported by Turtle.** open-bsp-whatsmeow is developed with the support of
[Turtle](https://turtle.xyz), which builds the WhatsApp sensor of its Sonar
product on it.
