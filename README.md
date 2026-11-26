# Telegram → Bitrix24

The bot listens to ordinary text messages in Telegram groups and creates a
Bitrix24 contact and lead for new repair requests.

## Intake rule (26 November 2026)

**Every observed message with a recognized Russian phone is a lead
candidate.** Accepted formats include `+7`, `7`, `8`, and bare 10-digit
mobile numbers beginning with `9`. It does not matter whether the message is
long, includes only a phone, says `оплата` / `перезвон` / `отказ`, or is a
reply with a quoted number. No keyword-based classifier can suppress a
phone-bearing event before CRM deduplication. There are no confidence
thresholds or manual approval steps for new phone-bearing messages.

Only messages without a recognized phone are ignored. Repeated numbers are
still blocked by the **CRM contact + lead phone duplicate check**: if the
number already exists, a new lead is not created. That policy can reject
valid new clients when a partner reuses temporary numbers.

Short example accepted:

`89775179200 Борис. М Крылатское с/у плиточные работы. Оп Любовь`

For groups with no source mapped by title, an explicit `Оп Любовь` marker
selects the existing `Трафик Любовь` source. Recognized group titles take
precedence over markers in message text.

## AI

AI is **off by default**; ordinary messages are parsed locally and the
original text is copied into the lead comment. An opt-in `USE_AI_PARSER=true`
plus `GROQ_API_KEY` enables Groq for additional field extraction; if parsing
fails, the local parser remains the fallback.

## Checks before deployment

### Reliable delivery and Railway configuration

New requests are journaled in a SQLite `pending` table *before* attempting
CRM writes. Transient failures are retried with bounded exponential backoff
(10 seconds to 1 hour); successful events are removed. On restart, the retry
worker resumes pending events. After three failed CRM delivery attempts, the
designated Telegram admin is alerted privately; notification errors are also
persisted and retried. Each Telegram event/phone has a deterministic UID,
so a successful partial delivery will be recognized on replay.

Polling now subscribes to **new messages, edited messages, and admin button
callbacks**. If a partner edits an old message to include a phone or job
details, the edited version is classified too. Captions of photos, documents,
and videos are also inspected for lead details. The SQLite `intake_events`
audit table retains every *observed* phone-bearing message's original text,
classification reason, confidence, and delivery state (`created`, `duplicate`,
`review`, `rejected`, `retry`, or `skipped`). This makes misses diagnosable but does not
recover messages Telegram never delivered to the bot. Only the trusted
`REVIEW_ADMIN_CHAT_ID` can use `/intake_stats` in a private chat for the last
24 hours' outcomes and `/intake_last` for 10 recent event IDs and reasons.
These diagnostic commands do not write to CRM.

**Important:** configure `QUEUE_DB_PATH` on a **persistent Railway volume**,
e.g. `/data/telegram_pending.sqlite3`. The default relative path is suitable
for local testing but may disappear on Railway redeploys. A single bot replica
is assumed: SQLite and the CRM UID lookup are not a distributed lock. Ensure
only one polling process owns the Telegram bot token.

Set `ADMIN_USER_IDS` to comma-separated Telegram numeric user IDs for the
diagnostic `/test`, `/cache`, `/sources` commands. Without this setting those
commands are disabled. Keep `USE_AI_PARSER=false` unless third-party AI data
processing is explicitly intended.

### Admin alerts and legacy manual review

The old `manual_review` table and its approval callbacks are retained for
previously queued reviews. **No new message with a phone requires approval**:
it is immediately sent to the CRM delivery queue, avoiding missed customers
due to vague status words. New failed deliveries generate a private admin
alert after three unsuccessful attempts, while retries continue automatically.

- Set `REVIEW_ADMIN_CHAT_ID` to **one trusted person's Telegram numeric ID**;
  this user receives customer names, phone numbers, and raw chat text.
  Alternatively, if `ADMIN_USER_IDS` contains exactly one ID, that ID is used.
- The admin must send `/start` to the bot in a private Telegram chat before
  Telegram permits the bot to send private notifications. `/myid` in that chat
  returns the admin's numeric ID for configuration.
- Without either configuration, failures remain in the persistent CRM retry
  queue, but private alerts cannot be sent. Once an admin is configured and
  the bot restarts, unsent retry alerts can be delivered.
- Confirming atomically moves a message to the normal Bitrix retry queue, and
  the existing Telegram UID deduplication applies. If Bitrix is unavailable,
  the confirmation stays in the persistent queue and retries automatically.
  Rejecting keeps only review metadata, without the original text. Repeated
  button presses never create additional CRM leads.
- Failed private notifications retry with backoff. Very rarely, a crash after
  Telegram accepts a notification but before its receipt is journaled can
  create two notification messages. Only the first confirmation is applied.
- Admins should periodically reconcile Telegram messages against CRM:
  Telegram updates that were never received cannot be recovered from the
  local journal, and duplicate phone matches can reject genuine new clients.

Never set the review recipient to a shared group or an unverified Telegram ID.
The review table may retain personal data until a decision is made; protect
and back up the Railway volume accordingly.

The `intake_events` audit retains raw text (including phone numbers) even for
delivered and rejected messages. Back up and protect this volume and establish
an appropriate retention/deletion policy for customer information; there is
no automatic expiry in this version.

The pending queue contains original Telegram messages, including names and
phone numbers, **until delivery succeeds**. Protect the volume with Railway
access controls and backups. Never commit the SQLite file.

Run offline tests without a Telegram token or Bitrix24 credentials:

```bash
python -m unittest discover -s tests -v
```

For a **read-only metadata audit**, run `python audit_crm_fields.py` in a
trusted environment with the existing `BITRIX_URL` variable. It calls only
`crm.lead.fields`, `crm.contact.fields`, `crm.lead.userfield.list`, and
`crm.status.list`. It prints field/status metadata, never the webhook URL or
customer records. Do not paste the webhook URL into an issue, commit, or log.

The integration still requires a live staging smoke test before production.
An opt-in test harness is available at `tests/test_bitrix_integration.py`.
It refuses any host other than `b24-frslge.bitrix24.ru`, requires the UID
field to exist before writing, creates a single synthetic contact+lead,
verifies their linkage and UID, and deletes only the IDs it created in a
`finally` block. If cleanup fails, it reports the exact IDs for manual
recovery. It is **never** invoked by offline unit tests or normal bot startup.
Run only with `TEST_BITRIX_URL` configured in a trusted test environment.
Known limitations: the SQLite queue is durable only if backed by a mounted
volume; Bitrix contact creation may succeed even if lead creation fails. Real
CRM credentials and production messages are not used by
the offline tests. A GitHub push can trigger an automatic Railway deployment
when that branch is linked to the service; verify the live deployment
separately before relying on new functionality.

The field labelled `UF_CRM_REQUEST_UID` was confirmed by a **read-only** REST
audit of the production portal on 2026-11-18 as `UF_CRM_1776153852` (string).
The bot now writes a deterministic Telegram request UID to this field and
checks `crm.lead.list` before creating a lead. **A different Telegram message
is not a new customer:** before creating a contact or lead, the bot also calls
`crm.duplicate.findByComm` for both CONTACT and LEAD using the normalized phone.
If either exists in Bitrix24 (regardless of the partner, name, lead stage or
work description), the new Telegram request is discarded as a duplicate. This
is deliberately strict: partners reusing temporary phone numbers will have
legitimate new requests rejected until the policy is changed.

After an event passes its initial phone check, a `phone_prechecks` SQLite
journal entry is committed **before** any CRM write. If contact creation works
but lead creation fails, retrying the same Telegram event may reuse that
contact without being blocked as a duplicate of itself. A separate Telegram
event with the same phone is still rejected. If the duplicate search fails,
no CRM write occurs and the pending event is retried.
However, this lookup is not an atomic uniqueness constraint: simultaneous
replicas, a network timeout during creation, or a crash between the lookup and
write can still create duplicates. Exactly-once delivery is **not guaranteed**
until a CRM-side atomic uniqueness guarantee or reconciliation workflow exists.
The portal also does not expose `TYPE_ID` in `crm.lead.fields`; that field is
omitted. Lead and contact `COMMENTS` contain the original Telegram text only;
parsed metadata is not appended to the comment.

PII in routine logging has been reduced. Existing Railway historical logs are
not modified or deleted by this patch.
