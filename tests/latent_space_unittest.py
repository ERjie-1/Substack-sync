"""Pure definitions and synthetic MIME/HTML only; no credentials, API or writes."""
import ast
import base64
import hashlib
import html
import quopri
import re
import unittest
from pathlib import Path
from urllib.parse import urlsplit
ROOT = Path(__file__).resolve().parents[1]

def load():
    tree = ast.parse((ROOT / 'sync_substack.py').read_text())
    constants = {'GMAIL_QUERY', 'SOURCE_MAPPING', 'DB2_EXCLUDED_SOURCES', 'DEFAULT_SYNC_LOOKBACK_DAYS'}
    nodes = [ast.ImportFrom(module='__future__', names=[ast.alias(name='annotations')], level=0)]
    nodes += [n for n in tree.body if isinstance(n, ast.FunctionDef) or
              (isinstance(n, ast.Assign) and any(isinstance(t, ast.Name) and t.id in constants for t in n.targets))]
    namespace = dict(re=re, html=html, quopri=quopri, hashlib=hashlib, base64=base64, urlsplit=urlsplit)
    exec(compile(ast.fix_missing_locations(ast.Module(body=nodes, type_ignores=[])), str(ROOT / 'sync_substack.py'), 'exec'), namespace)
    return namespace

class LatentSpaceTests(unittest.TestCase):
    def setUp(self): self.n = load()
    def test_new_and_old_senders_same_source_and_exclusion(self):
        addresses = ['swyx@substack.com', 'swyx+ainews@substack.com', 'lspace@mail.beehiiv.com', 'lspace@mail.latent.space']
        for address in addresses:
            self.assertIn(address, self.n['GMAIL_QUERY'])
            self.assertEqual(self.n['extract_sender_tag']('Latent Space <'+address+'>'), 'LatentSpace')
        self.assertEqual(self.n['DB2_EXCLUDED_SOURCES'], {'Robs', 'LatentSpace', '本杰明'})
        self.assertEqual(self.n['DEFAULT_SYNC_LOOKBACK_DAYS'], 21)
    def test_explicit_current_issue_beats_body_older_article(self):
        for marker in [
            'View in browser (https://mail.beehiiv.com/click?id=current)',
            '<a href="https://latent.space/p/current?utm_source=email">View in browser</a>',
            'View this post on the web at https://swyx.substack.com/p/current?utm_source=email',
        ]:
            text = 'https://latent.space/p/older-article\n' + marker
            url = self.n['extract_article_url'](text, 'LatentSpace')
            self.assertIn('current', url)
            self.assertNotIn('older', url)
        self.assertEqual(self.n['normalize_url']('https://latent.space/p/current/?utm_source=email'), 'https://latent.space/p/current')
    def test_two_issues_with_shared_old_link_keep_distinct_identity(self):
        for kind in ['plain', 'html']:
            urls = []
            for issue in ['alpha', 'beta']:
                link = 'https://mail.beehiiv.com/click?id=' + issue
                marker = 'View in browser ('+link+')' if kind == 'plain' else '<a href="'+link+'">View in browser</a>'
                urls.append(self.n['extract_article_url'](marker+'<p>See https://latent.space/p/common-older-issue</p>', 'LatentSpace'))
            self.assertNotEqual(*urls)
            self.assertTrue(all('common-older' not in u for u in urls))
    def test_unmarked_body_link_does_not_become_issue_identity(self):
        self.assertEqual(self.n['extract_article_url']('<a href="https://latent.space/p/older">Related reading</a>', 'LatentSpace'), '')
    def test_labeled_browser_redirect_keeps_identity_query(self):
        template = '<a href="https://mail.beehiiv.com/click?id={}&amp;token=fixture"><span>View in browser</span></a>'
        urls = [self.n['extract_article_url'](template.format(i), 'LatentSpace') for i in [1, 2]]
        self.assertEqual(urls[0], 'https://mail.beehiiv.com/click?id=1&token=fixture')
        self.assertNotEqual(*[self.n['normalize_url'](u) for u in urls])
        self.assertEqual(self.n['extract_article_url']('View in browser (https://mail.beehiiv.com/click?id=3)', 'LatentSpace'), 'https://mail.beehiiv.com/click?id=3')
    def test_unsubscribe_ad_and_lookalike_not_selected(self):
        for text in ['<a href="https://mail.beehiiv.com/click?id=ad">Buy</a>',
                     '<a href="https://mail.beehiiv.com/unsubscribe">Unsubscribe</a>',
                     '<a href="https://mail.beehiiv.com.evil.test/x">View in browser</a>',
                     '<a href="https://latent.space.evil.test/p/x">Read</a>']:
            self.assertEqual(self.n['extract_article_url'](text, 'LatentSpace'), '')
    def test_legacy_sources_url_behavior_unchanged(self):
        self.assertEqual(self.n['extract_article_url']('View this post on the web at https://swyx.substack.com/p/old-article?utm_source=x', 'LatentSpace'), 'https://swyx.substack.com/p/old-article')
        self.assertEqual(self.n['extract_article_url']('View in browser (https://example.com/p/post?tracking=x)'), 'https://example.com/p/post')
        self.assertEqual(self.n['extract_article_url']('https://latent.space/p/new', 'Robs'), '')
    def test_malformed_legacy_cleanup_does_not_raise(self):
        self.assertEqual(self.n['clean_url']('https://[broken?tracking=x'), 'https://[broken')

    def test_sender_migration_preserves_title_date_identity(self):
        title = self.n['decode_html_entities']('Agent &amp; Model')
        old = self.n['extract_sender_tag']('swyx@substack.com')
        new = self.n['extract_sender_tag']('lspace@mail.beehiiv.com')
        self.assertEqual(self.n['generate_unique_id'](title, old, '2026-11-30'), self.n['generate_unique_id'](title, new, '2026-11-30'))
        self.assertEqual(title, 'Agent & Model')
    def test_beehiiv_mime_html_blocks_and_image(self):
        text = '<h2>Agent research</h2><p>A complete paragraph about tools and models.</p><img src="https://media.beehiiv.com/cdn-cgi/image/width=800/public/fixture.png">'
        encoded = base64.urlsafe_b64encode(text.encode()).decode()
        payload = {'mimeType': 'multipart/alternative', 'parts': [{'mimeType': 'text/html', 'body': {'data': encoded}}]}
        plain, markup = self.n['get_email_body'](payload)
        self.assertEqual(markup, text)
        blocks = self.n['html_to_notion_blocks'](markup)
        self.assertTrue(any(b['type'] == 'paragraph' for b in blocks))
        self.assertTrue(any(b['type'] == 'image' for b in blocks))
        self.assertIn('tools and models', str(blocks))

if __name__ == '__main__': unittest.main()
