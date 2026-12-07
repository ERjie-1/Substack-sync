# New originals in the existing second database

The second database receives the existing complete bilingual body with images, using
its Name / Date / URL / 发件人 / 类型 fields. It never receives source-system URLs,
identifiers, or the completion marker. URL stays null. Date preserves the verified
original HTML timestamp with offset. Source pages can already be archived by the
Articles consumer; only the producer's `处理中` status prevents forwarding.
The source and recipient are queried using each database's existing sender
options. Writes require the recipient's existing `Article` type. If the recipient
has no matching sender option, there is no sender-filtered lookup for that run.
The first eligible page submits `semianalysis` by name, which lets Notion add the
option with the existing write permission. Titles created within that run are
checked in memory. Later runs use the existing sender option for title lookup.
A producer detail URL or producer marker identifies an original.
Ordinary mail is skipped. Identified originals still require a complete marker
and verified body.

Disabled by default. After review and installing the producer timestamp change,
set the production environment variable `SEMIANALYSIS_ORIGINALS_FROM` to the exact
activation instant (ISO 8601 with timezone). Do not backdate it. Do not change or
unset it to recover a failed run: that changes who owns mail delivery and the
historical boundary. No old article or existing page is replayed. Production
activation and the first natural delivery remain separate acceptance steps.

The existing scheduled workflow uses the existing DB2 client and token. The main
source database and recipient database are explicitly bound. No new sender,
credential, timer, external storage, or writer service is introduced. Once enabled,
mail continues to DB1 but SemiAnalysis mail no longer creates DB2 pages, including
manual bounded mail recovery. Other newsletter sources retain their routing.

Images are downloaded without credentials from the allowlisted source image
endpoint, bounded to 20 MiB, identified by bytes (the source sends octet-stream),
and uploaded directly to Notion. No original image URL is included in the upload
request. File names are content hashes. No external_url import mode is used.
The official API contract is documented at:
https://developers.notion.com/guides/data-apis/uploading-small-files
A local unauthenticated download and mocked upload validate only preparation;
actual GitHub egress, DB2 permissions and file upload are first-natural-run checks.

## Failure handling

Scheduled runs queue instead of cancelling the prior run. Before forwarding, the
immediately prior scheduled run's receipt must be recovered with its artifact
SHA-256 verified. A pre-activation predecessor allows first initialization.
Missing/expired/corrupt receipts after activation are a hold, even if that run
failed or was cancelled. Never select an older successful run to bypass it.
A change to the activation value cannot reset an existing journal. Journal
restoration and forwarding run only on the first attempt of a scheduled run.
GitHub reruns may process mail and store a separate mail receipt. They cannot
replace the first attempt's forwarding journal.

A durable create intent is written before calling the reused page client. All
unknown creates and partial writes remain held with their known page ID; they are
not recreated or automatically appended. Full title lookup against the recipient
also holds existing mail copies instead of creating another page. Source content
hash and identity must validate before export. Text, image hosting/type/order,
block count, title and publication instant are read back before completion. This
does not certify downloaded image bytes against Notion's later served image bytes.

The forwarding step reports its own failure and retains the run artifact. It does
not stop unrelated mail processing. No manual replay route is added. A held row
requires a separately reviewed reconciliation; do not delete state, change the
activation instant, or replay the workflow to erase an uncertain outcome.

Before enabling, record this route and activation in the existing workflow catalog.
Do not declare delivery until the first new original is observed in the target.

## TMTB Weekly

TMTB Weekly uses the same bound databases, image hosting and receipt pipeline,
with a separate journal and production variable `TMTB_WEEKLY_ORIGINALS_FROM`.
Leave this variable unset until the recipient's sender options and the
publication evidence are confirmed. The required sender is `tmtbreakout`.
An existing alias with a different spelling holds the route pending alignment.
If there is no alias, the first eligible page may add `tmtbreakout` by name.

Only producer originals with a TMTB Weekly title and the TMTB source tag are
eligible. The verified original publication timestamp must be on or after the
independent activation instant. An ingest date, a collection time, or a provider
timestamp without a verified timezone does not qualify. Mail to DB1 and other
TMTB mail keep their existing behavior. Once enabled, only TMTB Weekly mail is
excluded from DB2. For recurring titles, existing copies within one publication
day hold for review while earlier weekly editions do not suppress a new issue.
