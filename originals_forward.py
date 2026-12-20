"""Forward new complete originals through the existing DB2 client and schedule.

Disabled without an explicit UTC/offset cutover. Never imports historical pages,
never retries uncertain page writes, and never exports internal provenance.
"""
import copy
import hashlib
import json
import os
import re
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import unquote, urlencode, urlsplit

import requests

SOURCE_DB = '2e6a1f0a5b4880489a1bef0d3fd7b4f4'
TARGET_DB = '2ec89a95fbc080759af0d75aedee3b18'
MARKER = 'ALPHAENGINE_NEWSLETTER_V1 '
ORIGINAL_URL = re.compile(
    r'https://www\.alphaengine\.top/api/v1/kmpsummary/summary/detail/[^/?#]+/true'
)
FORBIDDEN = re.compile(r'alphaengine\.top|alphaengine_doc_id|ALPHAENGINE_', re.I)
TMTB_INTERNAL = re.compile(r'alpha[\s_-]*engine|inst_2dd2576a', re.I)
STATE_PATH = Path('sync_receipts/originals_state.json')
MAX_IMAGE = 20 * 1024 * 1024
SGT = timezone(timedelta(hours=8))
PAGE_ID = re.compile(r'[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}', re.I)
DOCUMENT_CHECK_CODES = frozenset({
    'block_pagination_incomplete', 'nested_source_not_supported',
    'source_completion_marker_invalid', 'source_body_hash_mismatch', 'source_identity_mismatch',
    'original_publication_time_unknown', 'tmtb_source_tag_mismatch',
    'tmtb_issue_date_missing_or_invalid', 'publication_in_future',
    'internal_provenance_in_external_payload', 'source_image_not_external',
    'image_origin_not_allowlisted', 'image_download_failed', 'image_over_single_part_limit',
    'image_bytes_not_supported', 'file_upload_create_failed', 'file_upload_id_invalid',
    'file_upload_send_failed',
    'unsupported_source_block', 'unsupported_rich_text', 'page_create_unconfirmed',
    'recipient_page_binding_mismatch', 'recipient_block_count_mismatch',
    'recipient_block_type_mismatch', 'recipient_nested_block',
    'recipient_image_not_hosted', 'recipient_text_mismatch', 'recipient_title_mismatch',
    'recipient_sender_mismatch', 'recipient_article_type_mismatch', 'recipient_url_not_blank',
    'recipient_issue_date_mismatch', 'recipient_publication_time_mismatch',
    'reconciliation_source_mismatch',
})
TMTB_WEEKLY_TITLE = re.compile(r'^tmtb\s+weekly\b', re.I)


@dataclass(frozen=True)
class OriginalRoute:
    activation_variable: str
    state_path: Path
    sender_keys: frozenset
    recipient_sender: str
    weekly_only: bool = False


SEMIANALYSIS = OriginalRoute('SEMIANALYSIS_ORIGINALS_FROM', STATE_PATH,
                            frozenset({'semianalysis'}), 'semianalysis')
TMTB_WEEKLY = OriginalRoute('TMTB_WEEKLY_ORIGINALS_FROM',
                           STATE_PATH.with_name('tmtb_weekly_originals_state.json'),
                           frozenset({'tmtb', 'tmtbreakout', 'tmtbweekly'}), 'tmtbreakout', True)


def active_route():
    return {'semianalysis': SEMIANALYSIS, 'tmtb_weekly': TMTB_WEEKLY}[
        os.environ.get('ORIGINALS_ROUTE', 'semianalysis')]


def timestamp(value):
    dt = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if dt.tzinfo is None:
        raise ValueError('timestamp_timezone_required')
    return dt


def cutover(route=SEMIANALYSIS):
    raw = os.environ.get(route.activation_variable, '').strip()
    if not raw:
        return None
    timestamp(raw)
    return raw


def require_first_attempt():
    if os.environ.get('GITHUB_RUN_ATTEMPT') != '1':
        raise ValueError('originals_require_first_run_attempt')


def sender_key(sender):
    return re.sub(r'\s+', '', sender.casefold())


def mail_db2_allowed(sender, subject=''):
    key = sender_key(sender)
    if key in SEMIANALYSIS.sender_keys:
        enabled = cutover(SEMIANALYSIS)
    elif key in TMTB_WEEKLY.sender_keys and TMTB_WEEKLY_TITLE.match(subject.strip()):
        enabled = cutover(TMTB_WEEKLY)
    else:
        return True
    return not (enabled and timestamp(enabled) <= datetime.now(timezone.utc))


def state_matches(state, enabled, route):
    expected_route = route.activation_variable if route.weekly_only else None
    return (state.get('schema') == 'originals_state.v1' and state.get('enabled_from') == enabled
            and state.get('target') == TARGET_DB and state.get('route') == expected_route
            and isinstance(state.get('documents'), dict))


def save_state(state, route=SEMIANALYSIS):
    path = route.state_path
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix('.tmp')
    with tmp.open('w') as f:
        json.dump(state, f, ensure_ascii=False, indent=2)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def clean_external(payload, route=SEMIANALYSIS):
    text = payload if isinstance(payload, str) else json.dumps(payload, ensure_ascii=False)
    if FORBIDDEN.search(text) or (route.weekly_only and TMTB_INTERNAL.search(text)):
        raise ValueError('internal_provenance_in_external_payload')


def rich_text(block):
    field = 'caption' if block['type'] == 'image' else 'rich_text'
    return ''.join(x.get('text', {}).get('content', x.get('plain_text', ''))
                   for x in block[block['type']].get(field, []))


def read_blocks(api, page):
    rows, cursor = [], None
    while True:
        query = {'page_size': 100}
        if cursor:
            query['start_cursor'] = cursor
        result = api._request('GET', '/blocks/' + page + '/children?' + urlencode(query), {})
        rows.extend(result['results'])
        if not result.get('has_more'):
            return rows
        nxt = result.get('next_cursor')
        if not nxt or nxt == cursor or len(rows) > 10000:
            raise ValueError('block_pagination_incomplete')
        cursor = nxt


def query_all(api, database, payload):
    rows, cursor = [], None
    while True:
        result = api.query_database(database, start_cursor=cursor, payload=payload)
        rows.extend(result['results'])
        if not result.get('has_more'):
            return rows
        nxt = result.get('next_cursor')
        if not nxt or nxt == cursor or len(rows) > 10000:
            raise ValueError('database_pagination_incomplete')
        cursor = nxt


def verified_original(page, blocks):
    if any(b.get('has_children') for b in blocks):
        raise ValueError('nested_source_not_supported')
    markers = [(i, rich_text(b)) for i, b in enumerate(blocks)
               if b['type'] == 'paragraph' and rich_text(b).startswith(MARKER)]
    if len(markers) != 1 or markers[0][0] != len(blocks) - 1:
        raise ValueError('source_completion_marker_invalid')
    meta = json.loads(markers[0][1][len(MARKER):])
    from canonical_markdown import document
    content = document(meta, blocks[:-1])
    if hashlib.sha256(content.encode()).hexdigest() != meta['sha256']:
        restored = copy.deepcopy(blocks[:-1])
        for b in restored:
            if b['type'] == 'paragraph' and not rich_text(b):
                b['paragraph']['rich_text'] = [{'type': 'text', 'text': {'content': '\u200b'}}]
        content = document(meta, restored)
        if hashlib.sha256(content.encode()).hexdigest() != meta['sha256']:
            raise ValueError('source_body_hash_mismatch')
    props = page['properties']
    name = ''.join(x.get('plain_text', x.get('text', {}).get('content', ''))
                   for x in props['Name']['title'])
    if name != meta['title'] or props['Date']['date']['start'][:10] != meta['frontmatter']['date']:
        raise ValueError('source_identity_mismatch')
    return meta, blocks[:-1]


def publication_value(fm, route):
    if route.weekly_only:
        if 'source/TMTB' not in fm.get('tags', []):
            raise ValueError('tmtb_source_tag_mismatch')
        issue_date = fm.get('date', '')
        if not re.fullmatch(r'\d{4}-\d{2}-\d{2}', issue_date):
            raise ValueError('tmtb_issue_date_missing_or_invalid')
        date.fromisoformat(issue_date)
        return issue_date
    published = fm.get('published_at')
    if not published or fm.get('published_at_basis') != 'original_html_time':
        raise ValueError('original_publication_time_unknown')
    timestamp(published)
    return published


def allowed_image_url(url):
    if not isinstance(url, str) or re.search(r'[\s\x00-\x1f\x7f\\]', url):
        return False
    try:
        parsed = urlsplit(url)
    except ValueError:
        return False
    if parsed.scheme != 'https':
        return False
    # Match the entire authority, excluding userinfo, subdomains and other ports.
    host = parsed.netloc.lower().removesuffix(':443')
    if host == 'wechat.alphaengine.top':
        return parsed.path == '/kmpsummary/api/v1/summary/file/stream'
    prefix = {'substackcdn.com': '/image/fetch/',
              'substack-post-media.s3.amazonaws.com': '/public/images/'}.get(host)
    path = parsed.path
    if not prefix or not path.startswith(prefix) or not path[len(prefix):].strip('/'):
        return False
    # CDN paths embed escaped URLs. Reject dot segments even under repeated encoding.
    for _ in range(4):
        if '\\' in path or re.search(r'[\x00-\x1f\x7f]', path) or '..' in path.split('/'):
            return False
        decoded = unquote(path)
        if decoded == path:
            return True
        path = decoded
    return False


def check_image_url(url):
    if not allowed_image_url(url):
        raise ValueError('image_origin_not_allowlisted')


def image_bytes(url):
    check_image_url(url)
    session = requests.Session()
    session.trust_env = False
    with session.get(url, timeout=30, allow_redirects=False, stream=True) as response:
        if response.status_code != 200:
            raise ValueError('image_download_failed')
        chunks, size = [], 0
        for chunk in response.iter_content(65536):
            size += len(chunk)
            if size > MAX_IMAGE:
                raise ValueError('image_over_single_part_limit')
            chunks.append(chunk)
    data = b''.join(chunks)
    if data.startswith(b'\xff\xd8\xff'):
        mime, suffix = 'image/jpeg', '.jpg'
    elif data.startswith(b'\x89PNG\r\n\x1a\n'):
        mime, suffix = 'image/png', '.png'
    elif data[:6] in (b'GIF87a', b'GIF89a'):
        mime, suffix = 'image/gif', '.gif'
    elif data.startswith(b'RIFF') and data[8:12] == b'WEBP':
        mime, suffix = 'image/webp', '.webp'
    else:
        raise ValueError('image_bytes_not_supported')
    return data, mime, suffix


def upload_image(api, data, mime, suffix):
    # Same DB2 token; fixed official endpoint, no source URL is sent to Notion.
    headers = {'Authorization': 'Bearer ' + api.token, 'Notion-Version': '2026-12-01'}
    name = hashlib.sha256(data).hexdigest() + suffix
    response = requests.post(api.BASE_URL + '/file_uploads', headers=headers,
                             json={'mode': 'single_part', 'filename': name, 'content_type': mime},
                             timeout=30, allow_redirects=False)
    if response.status_code != 200:
        raise ValueError('file_upload_create_failed')
    upload_id = response.json().get('id', '')
    if not re.fullmatch(r'[0-9a-f-]{36}', upload_id):
        raise ValueError('file_upload_id_invalid')
    response = requests.post(api.BASE_URL + '/file_uploads/' + upload_id + '/send',
                             headers=headers, files={'file': (name, data, mime)},
                             timeout=90, allow_redirects=False)
    if response.status_code != 200 or response.json().get('status') != 'uploaded':
        raise ValueError('file_upload_send_failed')
    return upload_id


def external_blocks(blocks, image_loader, image_uploader):
    # Build and validate every block before the first download or upload.
    out, images = [], {}
    for original in blocks:
        kind = original.get('type') if isinstance(original, dict) else None
        if kind not in ('image', 'paragraph', 'heading_1', 'heading_2', 'heading_3', 'bulleted_list_item'):
            raise ValueError('unsupported_source_block')
        source = original.get(kind)
        if not isinstance(source, dict):
            raise ValueError('unsupported_source_block')
        field = 'caption' if kind == 'image' else 'rich_text'
        items = source.get(field, [] if kind == 'image' else None)
        if not isinstance(items, list):
            raise ValueError('unsupported_rich_text')
        rt = []
        for item in items:
            if (not isinstance(item, dict) or item.get('type') != 'text'
                    or not isinstance(item.get('text'), dict)
                    or not isinstance(item['text'].get('content'), str)):
                raise ValueError('unsupported_rich_text')
            rt.append({k: copy.deepcopy(item[k]) for k in ('type', 'text', 'annotations') if k in item})
        payload = {field: rt}
        if kind == 'image':
            external = source.get('external')
            if source.get('type') != 'external' or not isinstance(external, dict) or not external.get('url'):
                raise ValueError('source_image_not_external')
            url = external['url']
            check_image_url(url)
            payload.update(type='file_upload', file_upload={})
            images.setdefault(url, []).append(payload['file_upload'])
        block = {'object': 'block', 'type': kind, kind: payload}
        clean_external(block)
        out.append(block)

    for url, destinations in images.items():
        data, mime, suffix = image_loader(url)
        upload_id = image_uploader(data, mime, suffix)
        for destination in destinations:
            destination['id'] = upload_id
    return out


def properties(meta, sender, article_type, publication):
    payload = {'Name': {'title': [{'type': 'text', 'text': {'content': meta['title']}}]},
               'Date': {'date': {'start': publication}},
               'URL': {'url': None}, '发件人': {'select': {'name': sender}},
               '类型': {'select': {'name': article_type}}}
    clean_external(payload)
    return payload


def title_key(page):
    value = ''.join(x.get('plain_text', x.get('text', {}).get('content', ''))
                    for x in page['properties']['Name']['title'])
    return re.sub(r'\s+', ' ', value).strip().casefold()


def database_properties(api, database, expected):
    data = api._request('GET', '/databases/' + database, {})
    if data.get('id', '').replace('-', '') != expected:
        raise ValueError('database_schema_binding_mismatch')
    return data.get('properties', {})


def sender_options(schema, *, allow_missing=False, route=SEMIANALYSIS):
    sender = schema.get('发件人', {})
    if sender.get('type') != 'select':
        raise ValueError('sender_schema_mismatch')
    names = list(dict.fromkeys(
        option['name'] for option in sender['select']['options']
        if sender_key(option['name']) in route.sender_keys
    ))
    if not names and not allow_missing:
        raise ValueError('source_sender_option_missing')
    return names


def sender_filter(names):
    filters = [{'property': '发件人', 'select': {'equals': name}} for name in names]
    return filters[0] if len(filters) == 1 else {'or': filters}


def edition_day(value):
    if len(value) == 10:
        return date.fromisoformat(value)
    return timestamp(value).astimezone(SGT).date()


def readback_text(block):
    value = rich_text(block)
    # Producer placeholders and Notion's empty paragraph represent the same blank line.
    return '' if block['type'] == 'paragraph' and value == '\u200b' else value


class RecipientReadbackError(ValueError):
    def __init__(self, codes):
        self.codes = tuple(dict.fromkeys(codes))
        super().__init__(self.codes[0])


def verify_recipient(target, page_id, blocks, props, route):
    page = target._request('GET', '/pages/' + page_id, {})
    parent = page.get('parent', {}).get('database_id', '')
    if (page.get('id') != page_id or parent.replace('-', '') != TARGET_DB
            or page.get('archived') or page.get('in_trash')):
        raise ValueError('recipient_page_binding_mismatch')
    actual_blocks = read_blocks(target, page_id)
    actual_properties = page['properties']
    errors = []
    try:
        clean_external({'properties': actual_properties, 'blocks': actual_blocks}, route)
        for actual in actual_blocks:
            clean_external(rich_text(actual), route)
    except ValueError:
        errors.append('internal_provenance_in_external_payload')
    if len(actual_blocks) != len(blocks):
        errors.append('recipient_block_count_mismatch')
    for expected, actual in zip(blocks, actual_blocks):
        if expected['type'] != actual['type']:
            errors.append('recipient_block_type_mismatch')
            continue
        if actual.get('has_children'):
            errors.append('recipient_nested_block')
        if actual['type'] == 'image' and (
            actual['image'].get('type') != 'file' or not actual['image'].get('file', {}).get('url')
        ):
            errors.append('recipient_image_not_hosted')
        if readback_text(expected) != readback_text(actual):
            errors.append('recipient_text_mismatch')
    if title_key(page) != title_key({'properties': props}):
        errors.append('recipient_title_mismatch')
    for name, error in (('发件人', 'recipient_sender_mismatch'),
                        ('类型', 'recipient_article_type_mismatch')):
        if (actual_properties.get(name, {}).get('select') or {}).get('name') != props[name]['select']['name']:
            errors.append(error)
    if actual_properties.get('URL', {}).get('url', '') is not None:
        errors.append('recipient_url_not_blank')
    expected_date = props['Date']['date']['start']
    actual_date = actual_properties.get('Date', {}).get('date') or {}
    got_date = actual_date.get('start')
    if route.weekly_only:
        if got_date != expected_date or actual_date.get('end') is not None:
            errors.append('recipient_issue_date_mismatch')
    elif not publication_matches(got_date, expected_date) or actual_date.get('end') is not None:
        errors.append('recipient_publication_time_mismatch')
    if errors:
        raise RecipientReadbackError(errors)


def publication_matches(actual, expected):
    if not isinstance(actual, str):
        return False
    try:
        actual_utc = timestamp(actual).astimezone(timezone.utc)
    except ValueError:
        return False
    expected_utc = timestamp(expected).astimezone(timezone.utc)
    # Notion's Date property can discard seconds and fractional seconds.
    return actual_utc in (expected_utc, expected_utc.replace(second=0, microsecond=0))


def recoverable_write(row):
    count = row.get('total_blocks')
    confirmed = row.get('blocks_confirmed')
    return (row['status'] == 'needs_reconciliation'
            and isinstance(row.get('page_id'), str) and PAGE_ID.fullmatch(row['page_id'])
            and type(count) is int and count > 0 and type(confirmed) is int
            and confirmed == count)

def forward(source, target, source_db, target_db, state, enabled_from,
            save=None, image_loader=image_bytes, image_uploader=None, *, route=SEMIANALYSIS):
    if save is None:
        save = lambda data: save_state(data, route)
    start = timestamp(enabled_from)
    cutover_date = start.astimezone(SGT).date()
    if source_db.replace('-', '') != SOURCE_DB or target_db.replace('-', '') != TARGET_DB:
        raise ValueError('database_binding_mismatch')
    if not state_matches(state, enabled_from, route):
        raise ValueError('state_binding_mismatch')
    source_schema = database_properties(source, source_db, SOURCE_DB)
    target_schema = database_properties(target, target_db, TARGET_DB)
    for name, kind in {'Name': 'title', 'Date': 'date', 'URL': 'url', '类型': 'select'}.items():
        if target_schema.get(name, {}).get('type') != kind:
            raise ValueError('recipient_schema_mismatch')
    source_senders = sender_options(source_schema, route=route)
    target_senders = sender_options(target_schema, allow_missing=True, route=route)
    if len(target_senders) > 1:
        raise ValueError('recipient_sender_option_ambiguous')
    if route.weekly_only and target_senders and target_senders[0] != route.recipient_sender:
        raise ValueError('recipient_tmtb_sender_alignment_required')
    target_sender = target_senders[0] if target_senders else route.recipient_sender
    article_type = 'Article'
    if not any(option['name'] == article_type
               for option in target_schema['类型']['select']['options']):
        raise ValueError('recipient_article_type_option_missing')
    candidates = query_all(source, source_db, {'filter': {'and': [sender_filter(source_senders),
        {'timestamp': 'created_time', 'created_time': {'on_or_after': enabled_from}}]}})
    # A missing select option cannot be queried. The first eligible page
    # will create it by name; later runs query all matching recipient titles.
    existing = []
    if target_senders:
        existing = query_all(target, target_db, {'filter': sender_filter(target_senders)})
    # Weekly editions share a title. Keep their dates so an earlier edition
    # cannot block every subsequent issue. One day covers a legacy mail date's
    # timezone ambiguity while still holding same-edition copies.
    titles = {}
    for p in existing:
        key = title_key(p)
        if route.weekly_only and not TMTB_WEEKLY_TITLE.match(key):
            continue
        value = (p['properties'].get('Date', {}).get('date') or {}).get('start')
        day = edition_day(value) if route.weekly_only and value else None
        titles.setdefault(key, set()).add(day)
    results = []
    pending = {key for key, row in state['documents'].items() if row['status'] in
               ('needs_reconciliation', 'create_intent', 'partial')}
    for page in candidates:
        key = page['id']
        pending.discard(key)
        row = state['documents'].get(key)
        if row and not recoverable_write(row):
            results.append({'source_page_id': key, 'status': row['status']})
            continue
        try:
            if route.weekly_only and not TMTB_WEEKLY_TITLE.match(title_key(page)):
                if row is not None:
                    raise ValueError('reconciliation_source_mismatch')
                results.append({'source_page_id': key, 'status': 'non_weekly_skipped'})
                continue
            props = page['properties']
            url = props.get('URL', {}).get('url') or ''
            producer_url = ORIGINAL_URL.fullmatch(url)
            status = (props.get('状态', {}).get('select') or {}).get('name')
            if producer_url and status == '处理中':
                if row is not None:
                    raise ValueError('reconciliation_source_mismatch')
                results.append({'source_page_id': key, 'status': 'source_in_progress'})
                continue
            source_blocks = read_blocks(source, key)
            if not producer_url and not any(
                b['type'] == 'paragraph' and rich_text(b).startswith(MARKER.rstrip())
                for b in source_blocks
            ):
                if row is not None:
                    raise ValueError('reconciliation_source_mismatch')
                results.append({'source_page_id': key, 'status': 'non_original_skipped'})
                continue
            if status == '处理中':
                if row is not None:
                    raise ValueError('reconciliation_source_mismatch')
                results.append({'source_page_id': key, 'status': 'source_in_progress'})
                continue
            meta, source_blocks = verified_original(page, source_blocks)
            publication = publication_value(meta['frontmatter'], route)
            now = datetime.now(timezone.utc)
            if route.weekly_only:
                day = date.fromisoformat(publication)
                before_activation = day <= cutover_date
                in_future = day > now.astimezone(SGT).date()
            else:
                day = None
                published = timestamp(publication)
                before_activation = published < start
                in_future = published > now
            if before_activation:
                if row is not None:
                    raise ValueError('reconciliation_source_mismatch')
                results.append({'source_page_id': key, 'status': 'before_activation'})
                continue
            if in_future:
                raise ValueError('publication_in_future')
            normalized = re.sub(r'\s+', ' ', meta['title']).strip().casefold()
            props = properties(meta, target_sender, article_type, publication)
            clean_external(props, route)
            publication_key = 'issue_date' if route.weekly_only else 'published_at'
            if row is not None:
                if (row.get('source_sha256') != meta['sha256']
                        or row.get(publication_key) != publication
                        or row['total_blocks'] != len(source_blocks)):
                    raise ValueError('reconciliation_source_mismatch')
                verify_recipient(target, row['page_id'], source_blocks, props, route)
                row['status'] = 'complete'
                save(state)
                titles.setdefault(normalized, set()).add(day)
                results.append({'source_page_id': key, 'status': 'complete',
                                'page_id': row['page_id'], 'reconciled': True})
                continue
            previous_days = titles.get(normalized, set())
            if None in previous_days or any(abs((day - old).days) <= 1 for old in previous_days):
                results.append({'source_page_id': key, 'status': 'existing_title_needs_review'})
                continue
            # Check all recipient-visible text before uploading images.
            for b in source_blocks:
                clean_external(b['image'].get('caption', []) if b['type'] == 'image' else b, route)
                if route.weekly_only:
                    clean_external(rich_text(b), route)
            upload = image_uploader or (lambda data, mime, suffix: upload_image(target, data, mime, suffix))
            blocks = external_blocks(source_blocks, image_loader, upload)
            clean_external({'properties': props, 'children': blocks}, route)
            row = {'status': 'create_intent', 'source_sha256': meta['sha256'],
                   'total_blocks': len(blocks)}
            row[publication_key] = publication
            state['documents'][key] = row
            save(state)  # Intent survives any unknown create/append outcome.
            def progress(page_id, count, total):
                row.update(status='partial', page_id=page_id, blocks_confirmed=count)
                save(state)
            result = target.create_page_with_all_blocks(target_db, props, blocks, progress_callback=progress)
            if not result.get('id'):
                raise ValueError('page_create_unconfirmed')
            verify_recipient(target, result['id'], blocks, props, route)
            row.update(status='complete', page_id=result['id'], blocks_confirmed=len(blocks))
            save(state)
            titles.setdefault(normalized, set()).add(day)
            results.append({'source_page_id': key, 'status': 'complete', 'page_id': result['id']})
        except Exception as exc:
            if row is not None and row['status'] != 'needs_reconciliation':
                row['status'] = 'needs_reconciliation'
                save(state)
            receipt = {'source_page_id': key, 'status': 'held', 'error_type': type(exc).__name__}
            if isinstance(exc, ValueError):
                receipt['error_type'] = 'ValueError'
                codes = exc.codes if isinstance(exc, RecipientReadbackError) else exc.args
                safe_codes = [code for code in codes if isinstance(code, str)
                              and code in DOCUMENT_CHECK_CODES]
                if safe_codes:
                    receipt['error_code'] = safe_codes[0]
                    if len(safe_codes) > 1:
                        receipt['error_codes'] = safe_codes
            results.append(receipt)
    for key in sorted(pending):
        results.append({'source_page_id': key, 'status': state['documents'][key]['status']})
    return results


def main():
    route = active_route()
    enabled = cutover(route)
    if not enabled:
        print('Original forwarding disabled')
        return
    require_first_attempt()
    # This file must be seeded/restored by the fail-closed Actions restore step.
    state = json.loads(route.state_path.read_text())
    from sync_substack import NotionAPI, NOTION_API_TOKEN, NOTION_API_TOKEN_2, NOTION_DATABASE_ID, NOTION_DATABASE_ID_2
    if not NOTION_API_TOKEN or not NOTION_API_TOKEN_2:
        raise ValueError('notion_credentials_missing')
    rows = forward(NotionAPI(NOTION_API_TOKEN), NotionAPI(NOTION_API_TOKEN_2),
                   NOTION_DATABASE_ID, NOTION_DATABASE_ID_2, state, enabled, route=route)
    receipt = {'enabled_from': enabled, 'results': rows}
    receipt_path = route.state_path.with_name(route.state_path.name.replace('_state.', '_receipt.'))
    receipt_path.write_text(json.dumps(receipt, indent=2) + '\n')
    print(json.dumps(receipt))
    if any(r['status'] in ('held', 'needs_reconciliation', 'create_intent', 'partial', 'existing_title_needs_review') for r in rows):
        raise SystemExit(1)


if __name__ == '__main__':
    main()
