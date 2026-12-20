import copy
import hashlib
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch
import zipfile
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import originals_forward as f
import restore_originals_state as restore
from canonical_markdown import document

START = '2026-12-07T00:00:00Z'
TARGET_PAGE = 'aabbccdd-0000-4000-8000-111122223333'
PUBLISHED = '2026-12-07T01:00:00+00:00'
WEEKLY_START = '2026-11-29T17:00:00Z'
ISSUE_DATE = '2026-12-07'
PRODUCER_URL = 'https://www.alphaengine.top/api/v1/kmpsummary/summary/detail/123/true'

def text_block(text):
    return {'object': 'block', 'type': 'paragraph', 'paragraph': {'rich_text': [{'type': 'text', 'text': {'content': text}}]}}

def segmented_text(*segments):
    return [{'type': 'text', 'text': {'content': segment}} for segment in segments]

def sample(published=PUBLISHED, status='已处理', title='Synthetic original', tags=None,
           issue_date=ISSUE_DATE):
    body = [text_block('Full original paragraph'), text_block('完整译文'),
            {'object': 'block', 'type': 'image', 'image': {'type': 'external', 'external': {'url': 'https://wechat.alphaengine.top/kmpsummary/api/v1/summary/file/stream?file_path=a.jpg'}}}]
    fm = {'date': issue_date, 'alphaengine_doc_id': '123'}
    if published is not None:
        fm.update(published_at=published, published_at_basis='original_html_time')
    else:
        fm['date_basis'] = 'alphaengine_publish_time_unverified_original_date'
    if tags:
        fm['tags'] = tags
    meta = {'title': title, 'frontmatter': fm}
    meta['sha256'] = hashlib.sha256(document(meta, body).encode()).hexdigest()
    blocks = body + [text_block(f.MARKER + json.dumps(meta))]
    page = {'id': 'source-1', 'properties': {'Name': {'title': [{'text': {'content': meta['title']}}]},
             'Date': {'date': {'start': fm['date']}}, 'URL': {'url': PRODUCER_URL}, '状态': {'select': {'name': status}}}}
    return page, blocks

class API:
    def __init__(self, source=False):
        self.source = source
        self.page, self.blocks = sample()
        self.existing = []
        self.sender_options = ['semianalysis' if source else 'Semianalysis']
        self.article_types = ['Article', 'Chat']
        self.other_pages = {}
        self.creates = 0
        self.uploaded = 0
        self.mode = None
        self.filters = []
    def query_database(self, database, start_cursor=None, payload=None):
        self.filters.append(payload)
        query = payload['filter']
        if self.source:
            query = query['and'][0]
        clauses = query.get('or', [query])
        if any(clause['select']['equals'] not in self.sender_options for clause in clauses):
            raise ValueError('mock_http_400_unknown_select_option')
        pages = [self.page, *(page for page, _ in self.other_pages.values())] if self.source else self.existing
        return {'results': pages, 'has_more': False}
    def _request(self, method, path, body):
        if path.startswith('/databases/'):
            schema = {k: {'type': v} for k, v in
                      {'Name': 'title', 'Date': 'date', 'URL': 'url', '类型': 'select'}.items()}
            schema['发件人'] = {'type': 'select', 'select': {
                'options': [{'name': name} for name in self.sender_options]}}
            schema['类型']['select'] = {'options': [{'name': name} for name in self.article_types]}
            return {'id': f.SOURCE_DB if self.source else f.TARGET_DB, 'properties': schema}
        if path.startswith('/pages/'):
            return self.created
        page_id = path.split('/')[2]
        blocks = self.other_pages[page_id][1] if page_id in self.other_pages else self.blocks
        return {'results': blocks, 'has_more': False}
    def create_page_with_all_blocks(self, database, props, blocks, progress_callback):
        self.creates += 1
        if self.mode == 'create_unknown':
            raise TimeoutError()
        self.created = {'id': TARGET_PAGE, 'parent': {'database_id': database},
                        'properties': copy.deepcopy(props)}
        sender = props['发件人']['select']['name']
        if sender not in self.sender_options:
            self.sender_options.append(sender)
        self.existing.append(self.created)
        progress_callback(TARGET_PAGE, 0, len(blocks))
        if self.mode == 'append_unknown':
            raise TimeoutError()
        self.blocks = copy.deepcopy(blocks)
        for b in self.blocks:
            if b['type'] == 'image':
                b['image'] = {'type': 'file', 'file': {'url': 'https://files.notion.so/test.jpg'},
                              'caption': b['image']['caption']}
        if self.mode == 'text_drift':
            self.blocks[0] = text_block('truncated')
        if self.mode == 'caption_drift':
            self.blocks[-1]['image']['caption'] = [
                {'plain_text': 'Alpha'}, {'plain_text': 'Engine'},
            ]
        progress_callback(TARGET_PAGE, len(blocks), len(blocks))
        return {'id':TARGET_PAGE}

def state():
    return {'schema':'originals_state.v1','target':f.TARGET_DB,'enabled_from':START,'documents':{}}

class ForwardTests(unittest.TestCase):
    def setUp(self):
        self.src, self.dst, self.state = API(True), API(), state()
        self.saved = []
    def run_forward(self):
        return f.forward(self.src, self.dst, f.SOURCE_DB, f.TARGET_DB, self.state, START,
                         save=lambda d:self.saved.append(copy.deepcopy(d)),
                         image_loader=lambda u:(b'jpeg','image/jpeg','.jpg'),
                         image_uploader=lambda *a:'12345678-1234-1234-1234-123456789abc')
    def test_full_text_timestamp_images_and_processed_source(self):
        result = self.run_forward()
        self.assertEqual(result[0]['status'], 'complete')
        self.assertEqual(self.dst.created['properties']['Date']['date']['start'], PUBLISHED)
        self.assertIsNone(self.dst.created['properties']['URL']['url'])
        self.assertEqual(self.dst.created['properties']['发件人']['select']['name'], 'Semianalysis')
        self.assertEqual(self.dst.created['properties']['类型']['select']['name'], 'Article')
        self.assertEqual(f.rich_text(self.dst.blocks[0]), 'Full original paragraph')
        self.assertEqual(len(self.dst.blocks), 3)
        self.assertNotIn('待处理', json.dumps(self.src.filters,ensure_ascii=False))
        f.clean_external(self.dst.created)
        self.assertEqual(self.saved[0]['documents']['source-1']['status'],'create_intent')
    def test_each_database_queries_and_writes_its_existing_sender(self):
        self.src.sender_options.append('Citrini')
        self.dst.sender_options.append('Citrini')
        self.assertEqual(self.run_forward()[0]['status'], 'complete')
        source_filter = self.src.filters[0]['filter']['and'][0]
        self.assertEqual(source_filter['select']['equals'], 'semianalysis')
        self.assertEqual(self.dst.filters[0]['filter']['select']['equals'], 'Semianalysis')
        self.assertEqual(self.dst.created['properties']['发件人']['select']['name'], 'Semianalysis')

    def test_main_still_requires_sender_option(self):
        self.src.sender_options = ['Citrini']
        with self.assertRaisesRegex(ValueError, 'sender_option_missing'):
            self.run_forward()
        self.assertEqual(self.src.filters + self.dst.filters, [])
        self.assertEqual(self.dst.creates, 0)

    def test_ambiguous_recipient_sender_options_hold(self):
        self.dst.sender_options.append('SemiAnalysis')
        with self.assertRaisesRegex(ValueError, 'recipient_sender_option_ambiguous'):
            self.run_forward()
        self.assertEqual(self.src.filters + self.dst.filters, [])
        self.assertEqual(self.dst.creates, 0)

    def test_recipient_article_type_must_exist(self):
        self.dst.article_types = ['Chat']
        with self.assertRaisesRegex(ValueError, 'recipient_article_type_option_missing'):
            self.run_forward()
        self.assertEqual(self.dst.creates, 0)

    def test_first_run_with_no_eligible_original_leaves_options_untouched(self):
        self.dst.sender_options = ['Citrini']
        self.src.page, self.src.blocks = sample('2026-12-06T23:59:59Z')
        self.assertEqual(self.run_forward()[0]['status'], 'before_activation')
        self.assertEqual(self.dst.filters, [])
        self.assertEqual(self.dst.creates, 0)
        self.assertEqual(self.dst.sender_options, ['Citrini'])

    def test_first_eligible_page_creates_sender_option_and_dedup_remains(self):
        self.dst.sender_options = ['Citrini']
        duplicate = copy.deepcopy(self.src.page)
        duplicate['id'] = 'source-2'
        self.src.other_pages[duplicate['id']] = (duplicate, self.src.blocks)
        self.assertEqual([r['status'] for r in self.run_forward()],
                         ['complete', 'existing_title_needs_review'])
        self.assertEqual(self.dst.filters, [])
        self.assertEqual(self.dst.sender_options, ['Citrini', 'semianalysis'])
        self.assertEqual(self.dst.created['properties']['发件人']['select']['name'], 'semianalysis')
        self.assertEqual(self.dst.created['properties']['类型']['select']['name'], 'Article')
        self.assertEqual([r['status'] for r in self.run_forward()],
                         ['complete', 'existing_title_needs_review'])
        self.assertEqual(self.dst.filters[0]['filter']['select']['equals'], 'semianalysis')
        self.assertEqual(self.dst.creates, 1)

    def test_mixed_mail_complete_and_incomplete_originals_two_windows(self):
        for key, url, blocks in (
            ('mail', 'https://newsletter.example/p/article', [text_block('Mail copy')]),
            ('mail-no-url', None, [text_block('Mail copy without a URL')]),
            ('bad-original', PRODUCER_URL, [text_block('Original missing its completion marker')]),
            ('damaged-marker', None, [text_block(f.MARKER.rstrip())]),
        ):
            page, _ = sample()
            page['id'] = key
            page['properties']['URL']['url'] = url
            self.src.other_pages[key] = (page, blocks)
        expected = {'source-1': 'complete', 'mail': 'non_original_skipped',
                    'mail-no-url': 'non_original_skipped', 'bad-original': 'held',
                    'damaged-marker': 'held'}
        for _ in range(2):
            self.assertEqual({r['source_page_id']: r['status'] for r in self.run_forward()}, expected)
        self.assertEqual(self.dst.creates, 1)

    def test_no_history(self):
        self.src.page,self.src.blocks = sample('2026-12-06T23:59:59Z')
        self.assertEqual(self.run_forward()[0]['status'],'before_activation')
        self.assertEqual(self.dst.creates,0)
    def test_processing_is_not_ready(self):
        self.src.page,self.src.blocks = sample(status='处理中')
        self.assertEqual(self.run_forward()[0]['status'],'source_in_progress')
        self.assertEqual(self.dst.creates,0)
    def test_missing_time_is_held(self):
        self.src.page,self.src.blocks = sample(None)
        self.assertEqual(self.run_forward()[0]['status'],'held')
        self.assertEqual(self.dst.creates,0)
    def test_unknown_create_never_replayed(self):
        self.dst.mode='create_unknown'
        self.run_forward();self.run_forward()
        self.assertEqual(self.dst.creates,1)
        self.assertEqual(self.state['documents']['source-1']['status'],'needs_reconciliation')
    def test_unknown_append_keeps_page_never_recreates(self):
        self.dst.mode='append_unknown'
        self.run_forward();self.run_forward()
        self.assertEqual(self.dst.creates,1)
        self.assertEqual(self.state['documents']['source-1']['page_id'],TARGET_PAGE)
    def test_repeat_completed_zero_writes(self):
        self.run_forward();self.run_forward()
        self.assertEqual(self.dst.creates,1)
    def test_existing_mail_title_no_duplicate(self):
        self.dst.existing=[self.src.page]
        self.assertEqual(self.run_forward()[0]['status'],'existing_title_needs_review')
        self.assertEqual(self.dst.creates,0)
    def test_wrong_database_no_query_or_write(self):
        with self.assertRaises(ValueError):
            f.forward(self.src,self.dst,f.SOURCE_DB,'wrong',self.state,START)
        self.assertEqual(self.dst.filters,[])
    def test_source_corruption_rejected(self):
        self.src.blocks[0]=text_block('lost text')
        self.assertEqual(self.run_forward()[0]['status'],'held')
        self.assertEqual(self.dst.creates,0)
    def test_injected_internal_text_rejected(self):
        for payload in ['alphaengine.top','ALPHAENGINE_NEWSLETTER_V1','alphaengine_doc_id']:
            with self.assertRaises(ValueError):f.clean_external({'text':payload})
    def test_bad_readback_not_complete(self):
        self.dst.mode='text_drift'
        self.run_forward()
        self.assertEqual(self.state['documents']['source-1']['status'],'needs_reconciliation')
    def test_publication_requires_exact_instant_or_truncated_utc_minute(self):
        expected = '2026-12-10T02:40:53.520Z'
        for date in ('2026-12-10T02:40:53.520+00:00', '2026-12-10T10:40:00.000+08:00'):
            self.assertTrue(f.publication_matches(date, expected), date)
        for date in ('2026-12-10', '2026-12-10T02:40:00', '2026-12-10T02:39:00Z',
                     '2026-12-10T02:41:00Z', '2026-12-10T02:40:01Z',
                     '2026-12-10T02:40:53Z', '2026-12-11T02:40:00Z'):
            self.assertFalse(f.publication_matches(date, expected), date)

    def prepare_reconciliation(self):
        self.src.page, self.src.blocks = sample(published='2026-12-10T02:40:53.520Z')
        self.dst.mode = 'text_drift'
        self.assertEqual(self.run_forward()[0]['error_code'], 'recipient_text_mismatch')
        self.dst.blocks[0] = copy.deepcopy(self.src.blocks[0])
        self.dst.created['properties']['Date']['date']['start'] = '2026-12-10T10:40:00.000+08:00'
        return self.state['documents']['source-1']

    def test_full_confirmed_page_reconciles_with_gets_and_no_writes(self):
        row = self.prepare_reconciliation()
        with patch.object(self.dst, 'create_page_with_all_blocks', side_effect=AssertionError), \
             patch.object(f, 'external_blocks', side_effect=AssertionError), \
             patch.object(self.dst, '_request', wraps=self.dst._request) as api:
            result = self.run_forward()[0]
        self.assertEqual(result, {'source_page_id': 'source-1', 'status': 'complete',
                                  'page_id': TARGET_PAGE, 'reconciled': True})
        self.assertEqual(row['published_at'], '2026-12-10T02:40:53.520Z')
        self.assertEqual(row['status'], 'complete')
        self.assertEqual([c.args[0] for c in api.call_args_list], ['GET', 'GET', 'GET'])
        self.assertEqual(self.run_forward()[0]['status'], 'complete')
        self.assertEqual(self.dst.creates, 1)

    def test_ineligible_journal_stays_held_without_recipient_page_access(self):
        row = self.prepare_reconciliation()
        original = row.copy()
        mutations = ({'page_id': None}, {'blocks_confirmed': 2}, {'blocks_confirmed': True},
                     {'source_sha256': 'wrong'}, {'total_blocks': 4, 'blocks_confirmed': 4},
                     {'published_at': PUBLISHED})
        for update in mutations:
            with self.subTest(update=update):
                row.update(original)
                row.update(update)
                with patch.object(self.dst, '_request', wraps=self.dst._request) as api:
                    self.assertIn(self.run_forward()[0]['status'], ('held', 'needs_reconciliation'))
                self.assertEqual(len(api.call_args_list), 1)  # Schema only.
                self.assertEqual(row['status'], 'needs_reconciliation')
        self.assertEqual(self.dst.creates, 1)

    def test_missing_source_candidate_does_not_silently_complete(self):
        row = self.prepare_reconciliation()
        with patch.object(self.src, 'query_database', return_value={'results': [], 'has_more': False}):
            self.assertEqual(self.run_forward()[0]['status'], 'needs_reconciliation')
        self.assertEqual(row['status'], 'needs_reconciliation')

    def test_readback_diagnostics_collect_text_image_and_date_failures(self):
        row = self.prepare_reconciliation()
        self.dst.blocks[0] = text_block('wrong')
        self.dst.blocks[-1]['image']['type'] = 'external'
        self.dst.created['properties']['Date']['date']['start'] = '2026-12-10T02:41:00Z'
        result = self.run_forward()[0]
        self.assertEqual(result['error_codes'], ['recipient_text_mismatch',
                                                  'recipient_image_not_hosted',
                                                  'recipient_publication_time_mismatch'])
        self.assertEqual(row['status'], 'needs_reconciliation')
        self.assertEqual(self.dst.creates, 1)

    def test_reconciliation_rejects_a_page_in_another_database(self):
        row = self.prepare_reconciliation()
        self.dst.created['parent']['database_id'] = f.SOURCE_DB
        self.assertEqual(self.run_forward()[0]['error_code'], 'recipient_page_binding_mismatch')
        self.assertEqual(row['status'], 'needs_reconciliation')

    def test_arbitrary_value_error_is_not_copied_to_receipt(self):
        self.prepare_reconciliation()
        with patch.object(f, 'verify_recipient', side_effect=ValueError('private_value')):
            result = self.run_forward()[0]
        self.assertEqual(result, {'source_page_id': 'source-1', 'status': 'held',
                                  'error_type': 'ValueError'})

    def test_empty_placeholder_normalization_never_strips_nonempty_text(self):
        self.assertEqual(f.readback_text(text_block('\u200b')), '')
        self.assertEqual(f.readback_text(text_block('a\u200b')), 'a\u200b')

    def test_naive_timestamp_rejected(self):
        with self.assertRaises(ValueError):f.timestamp('2026-12-07T01:00:00')
    def test_mail_single_owner_and_disabled_compatibility(self):
        with patch.dict(os.environ,{'SEMIANALYSIS_ORIGINALS_FROM':START}):
            self.assertFalse(f.mail_db2_allowed('SemiAnalysis'))
            self.assertFalse(f.mail_db2_allowed('Semianalysis'))
            self.assertTrue(f.mail_db2_allowed('Citrini'))
        with patch.dict(os.environ,{'SEMIANALYSIS_ORIGINALS_FROM':''}):
            self.assertTrue(f.mail_db2_allowed('SemiAnalysis'))
    def test_native_image_sources_rehosted_once_per_url(self):
        urls = ['https://substackcdn.com/image/fetch/$s_!aD_m!,w_1100,c_limit/'
                'https%3A%2F%2Fsubstack-post-media.s3.amazonaws.com%2Fpublic%2Fimages%2Fa.png',
                'https://substack-post-media.s3.amazonaws.com:443/public/images/a.png']
        blocks = []
        for url in urls + urls:
            image = copy.deepcopy(self.src.blocks[-2])
            image['image']['external']['url'] = url
            blocks.append(image)
        upload = Mock(side_effect=['first', 'second'])
        with patch.object(f.requests, 'Session') as session:
            get = session.return_value.get
            response = get.return_value.__enter__.return_value
            response.status_code = 200
            response.iter_content.return_value = [b'\xff\xd8\xff']
            output = f.external_blocks(blocks, f.image_bytes, upload)
            self.assertEqual([c.args[0] for c in get.call_args_list], urls)
            for c in get.call_args_list:
                self.assertIs(c.kwargs['allow_redirects'], False)
        self.assertEqual(upload.call_count, 2)
        self.assertEqual([b['image']['file_upload']['id'] for b in output],
                         ['first', 'second'] * 2)
        self.assertNotIn('https', json.dumps(output))

    def test_preflight_rejects_late_invalid_blocks_without_network(self):
        first = self.src.blocks[-2]
        bad_caption = copy.deepcopy(first)
        bad_caption['image']['caption'] = [{'type': 'mention'}]
        for last, code in [
                (bad_caption, 'unsupported_rich_text'),
                ({'type': 'image', 'image': {'type': 'file'}}, 'source_image_not_external'),
                ({'type': 'divider'}, 'unsupported_source_block'),
                ({'type': 'paragraph', 'paragraph': {'rich_text': [{'type': 'equation'}]}},
                 'unsupported_rich_text')]:
            loader, upload = Mock(), Mock()
            with self.assertRaisesRegex(ValueError, code):
                f.external_blocks([first, last], loader, upload)
            loader.assert_not_called()
            upload.assert_not_called()

    def test_unsafe_late_image_holds_without_upload_or_url_in_receipt(self):
        prefix = 'https://substackcdn.com/image/fetch/'
        for url in ['https://eotrx.substackcdn.com/image/fetch/a',
                    'https://email.mg1.substack.com/image/fetch/a',
                    'https://substackcdn.com/other/a', 'https://substackcdn.com:444/image/fetch/a',
                    'https://@substackcdn.com/image/fetch/a', 'http://substackcdn.com/image/fetch/a',
                    'https://substack-post-media.s3.amazonaws.com/public/images/../a',
                    'https://substack-post-media.s3.amazonaws.com/private/a',
                    prefix + '../a', prefix + '%2e%2E%2fa', prefix + '%252e%252e%255ca']:
            with self.subTest(url=url):
                _, blocks = sample()
                meta = json.loads(f.rich_text(blocks.pop())[len(f.MARKER):])
                for i in range(17):
                    image = copy.deepcopy(blocks[-1])
                    image['image']['external']['url'] += str(i)
                    blocks.append(image)
                blocks[-1]['image']['external']['url'] = url + '?private=secret'
                meta['sha256'] = hashlib.sha256(document(meta, blocks).encode()).hexdigest()
                self.src.blocks = blocks + [text_block(f.MARKER + json.dumps(meta))]
                loader, upload = Mock(), Mock()
                result = f.forward(self.src, self.dst, f.SOURCE_DB, f.TARGET_DB, self.state,
                                   START, save=self.saved.append, image_loader=loader,
                                   image_uploader=upload)
                self.assertEqual(result, [{'source_page_id': 'source-1', 'status': 'held',
                                           'error_type': 'ValueError',
                                           'error_code': 'image_origin_not_allowlisted'}])
                loader.assert_not_called()
                upload.assert_not_called()
                self.assertEqual(self.dst.creates, 0)
                self.assertEqual(self.state['documents'], {})

    def test_image_unsafe_origin(self):
        for url in ['http://localhost/a','https://example.com/a','https://wechat.alphaengine.top.evil/a']:
            with self.assertRaises(ValueError):f.image_bytes(url)

class RestoreTests(unittest.TestCase):
    def setUp(self):
        self.env=patch.dict(os.environ,{'SEMIANALYSIS_ORIGINALS_FROM':START,'GITHUB_REPOSITORY':'ERjie-1/Substack-sync','GITHUB_RUN_ID':'100','GITHUB_RUN_ATTEMPT':'1'})
        self.env.start();self.addCleanup(self.env.stop)
        self.previous={'id':99,'status':'completed','created_at':'2026-12-07T00:01:00Z'}
        self.raw=self.make_zip(state())
        self.artifact={'id':1,'name':'substack-sync-receipt-99','expired':False,'digest':'sha256:'+hashlib.sha256(self.raw).hexdigest()}
    def make_zip(self, data):
        out=io.BytesIO()
        with zipfile.ZipFile(out,'w') as z:z.writestr('originals_state.json',json.dumps(data))
        return out.getvalue()
    def fetch(self,path):
        if path.endswith('/runs/100'):return {'event':'schedule','head_branch':'main'}
        if '/artifacts?' in path:return {'artifacts':[self.artifact]}
        return {'workflow_runs':[self.previous]}
    def test_rerun_cannot_restore_or_enter_original_forwarding(self):
        with patch.dict(os.environ, {'GITHUB_RUN_ATTEMPT': '2'}), \
                patch.object(restore, 'api') as fetch, patch.object(restore, 'save_state') as save, \
                patch.object(Path, 'read_text') as read_state:
            with self.assertRaisesRegex(ValueError, 'first_run_attempt'):
                restore.restore(fetch)
            with self.assertRaisesRegex(ValueError, 'first_run_attempt'):
                f.main()
        fetch.assert_not_called()
        save.assert_not_called()
        read_state.assert_not_called()

    def test_failed_previous_receipt_restores_uncertainty(self):
        data=state();data['documents']['source-1']={'status':'create_intent'}
        self.raw=self.make_zip(data);self.artifact['digest']='sha256:'+hashlib.sha256(self.raw).hexdigest()
        self.previous['conclusion']='failure'
        with patch.object(restore,'save_state') as save:
            restored=restore.restore(self.fetch,lambda a:self.raw)
        self.assertEqual(restored['documents']['source-1']['status'],'create_intent')
        save.assert_called_once()
    def test_missing_previous_artifact_never_resets(self):
        self.artifact['expired']=True
        with self.assertRaises(ValueError),patch.object(restore,'save_state') as save:
            restore.restore(self.fetch,lambda a:self.raw)
        save.assert_not_called()
    def test_inflight_previous_holds(self):
        self.previous['status']='in_progress'
        with self.assertRaises(ValueError):restore.restore(self.fetch,lambda a:self.raw)
    def test_first_run_seeds_only_before_activation(self):
        self.previous['created_at']='2026-12-06T23:59:59Z'
        out=io.BytesIO()
        with zipfile.ZipFile(out,'w') as z:z.writestr('legacy_receipt.json','{}')
        self.raw=out.getvalue();self.artifact['digest']='sha256:'+hashlib.sha256(self.raw).hexdigest()
        with patch.object(restore,'save_state'):
            self.assertEqual(restore.restore(self.fetch,lambda a:self.raw)['documents'],{})
    def test_digest_tamper_holds(self):
        with self.assertRaises(ValueError):restore.restore(self.fetch,lambda a:b'bad')
    def test_cutover_change_does_not_reset(self):
        data=state();data['enabled_from']='2026-12-06T00:00:00Z'
        self.raw=self.make_zip(data);self.artifact['digest']='sha256:'+hashlib.sha256(self.raw).hexdigest()
        with self.assertRaises(ValueError):restore.restore(self.fetch,lambda a:self.raw)

    def test_tmtb_uses_its_own_journal_and_does_not_reset_after_cutover(self):
        with patch.dict(os.environ, {f.TMTB_WEEKLY.activation_variable: START}):
            with self.assertRaisesRegex(ValueError, 'previous_state_unavailable'):
                restore.restore(self.fetch, lambda a: self.raw, route=f.TMTB_WEEKLY)
            self.previous['created_at'] = '2026-12-06T23:59:59Z'
            with patch.object(restore, 'save_state') as save:
                weekly_state = restore.restore(self.fetch, lambda a: self.raw, route=f.TMTB_WEEKLY)
            self.assertEqual(weekly_state['route'], f.TMTB_WEEKLY.activation_variable)
            save.assert_called_once_with(weekly_state, f.TMTB_WEEKLY)
            self.assertFalse(f.state_matches(weekly_state, START, f.SEMIANALYSIS))


class WeeklyForwardTests(unittest.TestCase):
    def setUp(self):
        self.src, self.dst = API(True), API()
        self.src.sender_options = ['TMTB']
        self.dst.sender_options = ['tmtbreakout']
        self.src.page, self.src.blocks = sample(published=None, title='TMTB Weekly', tags=['source/TMTB'])
        self.weekly_state = {**state(), 'route': f.TMTB_WEEKLY.activation_variable,
                             'enabled_from': WEEKLY_START}
        self.upload_image = Mock(return_value='12345678-1234-1234-1234-123456789abc')

    def forward(self):
        return f.forward(self.src, self.dst, f.SOURCE_DB, f.TARGET_DB, self.weekly_state, WEEKLY_START,
                         save=lambda data: None, image_loader=lambda url: (b'jpeg', 'image/jpeg', '.jpg'),
                         image_uploader=self.upload_image,
                         route=f.TMTB_WEEKLY)

    def existing_edition(self, published):
        previous = copy.deepcopy(self.src.page)
        previous['properties']['Date']['date']['start'] = published
        self.dst.existing = [previous]

    def test_recurring_title_next_week_is_new_and_retains_all_fields(self):
        self.existing_edition('2026-11-30')
        self.assertEqual(self.forward()[0]['status'], 'complete')
        props = self.dst.created['properties']
        self.assertEqual(props['发件人']['select']['name'], 'tmtbreakout')
        self.assertEqual(props['类型']['select']['name'], 'Article')
        self.assertEqual(props['Date']['date']['start'], ISSUE_DATE)
        self.assertEqual(self.weekly_state['documents']['source-1']['issue_date'], ISSUE_DATE)
        self.assertNotIn('published_at', self.weekly_state['documents']['source-1'])
        self.assertIsNone(props['URL']['url'])
        self.assertEqual(len(self.dst.blocks), 3)
        f.clean_external({'blocks': self.dst.blocks, 'props': props})

    def test_same_edition_legacy_mail_date_holds(self):
        self.existing_edition('2026-12-06')
        self.assertEqual(self.forward()[0]['status'], 'existing_title_needs_review')
        self.assertEqual(self.dst.creates, 0)

    def set_visible_text(self, block_kind, fragments):
        if block_kind == 'paragraph':
            self.src.blocks[0]['paragraph']['rich_text'] = fragments
        else:
            self.src.blocks[-2]['image']['caption'] = fragments
        meta = json.loads(f.rich_text(self.src.blocks[-1])[len(f.MARKER):])
        meta['sha256'] = hashlib.sha256(document(meta, self.src.blocks[:-1]).encode()).hexdigest()
        self.src.blocks[-1] = text_block(f.MARKER + json.dumps(meta))

    def test_normal_segmented_paragraph_preserves_complete_visible_text(self):
        first, second = 'x' * 1000, 'A short continuation.'
        self.set_visible_text('paragraph', segmented_text(first, second))
        self.assertEqual(self.forward()[0]['status'], 'complete')
        self.assertEqual(f.rich_text(self.dst.blocks[0]), first + second)
        self.upload_image.assert_called_once()
        self.assertEqual(self.dst.creates, 1)

    def test_split_internal_source_in_body_or_caption_is_rejected_before_upload(self):
        for kind in ('paragraph', 'image'):
            with self.subTest(kind=kind):
                self.src.page, self.src.blocks = sample(published=None, title='TMTB Weekly', tags=['source/TMTB'])
                self.set_visible_text(kind, segmented_text('x' * 995 + 'Alpha', 'Engine'))
                self.assertEqual(self.forward()[0]['status'], 'held')
                self.upload_image.assert_not_called()
                self.assertEqual(self.dst.creates, 0)
                self.assertEqual(self.weekly_state['documents'], {})

    def test_split_internal_source_on_caption_readback_requires_reconciliation(self):
        self.dst.mode = 'caption_drift'
        for _ in range(2):
            result = self.forward()[0]
            self.assertEqual(result['status'], 'held')
            self.assertEqual(result['error_code'], 'internal_provenance_in_external_payload')
            self.assertIn('recipient_text_mismatch', result['error_codes'])
        self.assertEqual(self.weekly_state['documents']['source-1']['status'], 'needs_reconciliation')
        self.assertEqual(self.dst.creates, 1)

    def test_weekly_reconciliation_still_requires_exact_date_only(self):
        self.dst.mode = 'text_drift'
        self.assertEqual(self.forward()[0]['error_code'], 'recipient_text_mismatch')
        self.dst.blocks[0] = copy.deepcopy(self.src.blocks[0])
        self.dst.created['properties']['Date']['date']['start'] = ISSUE_DATE + 'T00:00:00Z'
        self.assertEqual(self.forward()[0]['error_code'], 'recipient_issue_date_mismatch')
        self.dst.created['properties']['Date']['date']['start'] = ISSUE_DATE
        result = self.forward()[0]
        self.assertTrue(result['reconciled'])
        self.assertEqual(self.dst.creates, 1)

    def test_non_weekly_same_day_old_future_and_invalid_issue_dates_never_write(self):
        for title, issue_date, expected in (
            ('TMTB Morning Wrap', ISSUE_DATE, 'non_weekly_skipped'),
            ('TMTB Weekly', '2026-11-29', 'before_activation'),
            ('TMTB Weekly', '2026-11-30', 'before_activation'),
            ('TMTB Weekly', '2099-12-07', 'held'),
            ('TMTB Weekly', '2026-12-99', 'held'),
        ):
            with self.subTest(title=title, issue_date=issue_date):
                self.src.page, self.src.blocks = sample(
                    published=None, title=title, tags=['source/TMTB'], issue_date=issue_date,
                )
                self.assertEqual(self.forward()[0]['status'], expected)
        self.assertEqual(self.dst.creates, 0)

    def test_unknown_spelling_holds_and_absent_option_is_created_by_first_page(self):
        self.dst.sender_options = ['TMTB']
        with self.assertRaisesRegex(ValueError, 'recipient_tmtb_sender_alignment_required'):
            self.forward()
        self.assertEqual(self.dst.creates, 0)
        self.dst.sender_options = ['Citrini']
        self.assertEqual(self.forward()[0]['status'], 'complete')
        self.assertEqual(self.dst.sender_options, ['Citrini', 'tmtbreakout'])

    def test_mail_guard_is_independent_and_weekly_only(self):
        with patch.dict(os.environ, {
            'SEMIANALYSIS_ORIGINALS_FROM': '',
            f.TMTB_WEEKLY.activation_variable: START,
        }):
            self.assertFalse(f.mail_db2_allowed('TMTB', 'TMTB Weekly: Monday'))
            self.assertTrue(f.mail_db2_allowed('TMTB', 'TMTB Morning Wrap'))
            self.assertTrue(f.mail_db2_allowed('SemiAnalysis', 'Any subject'))
        with patch.dict(os.environ, {f.TMTB_WEEKLY.activation_variable: ''}):
            self.assertTrue(f.mail_db2_allowed('TMTB', 'TMTB Weekly'))

if __name__=='__main__':unittest.main()
