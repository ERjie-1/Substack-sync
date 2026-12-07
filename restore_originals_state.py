"""Restore the immediately preceding scheduled run, including failed runs.
Missing receipts after cutover are a hold, never an empty-state fallback.
"""
import hashlib
import io
import json
import os
import zipfile
from datetime import datetime, timezone
from urllib.parse import urlsplit
import requests
from originals_forward import (
    SEMIANALYSIS, TARGET_DB, active_route, cutover, require_first_attempt,
    save_state, state_matches, timestamp,
)


def api(path):
    response = requests.get('https://api.github.com/' + path,
                            headers={'Authorization': 'Bearer ' + os.environ['GH_TOKEN'],
                                     'Accept': 'application/vnd.github+json'},
                            timeout=30, allow_redirects=False)
    if response.status_code != 200:
        raise ValueError('github_state_read_failed')
    return response.json()


def restore(fetch=api, download=None, *, route=SEMIANALYSIS):
    enabled = cutover(route)
    if not enabled:
        return None
    require_first_attempt()
    if timestamp(enabled) > datetime.now(timezone.utc):
        raise ValueError('activation_in_future')
    repo = os.environ['GITHUB_REPOSITORY']
    if repo.casefold() != 'erjie-1/substack-sync':
        raise ValueError('repository_mismatch')
    current = os.environ['GITHUB_RUN_ID']
    me = fetch(f'repos/{repo}/actions/runs/{current}')
    if me['event'] != 'schedule' or me['head_branch'] != 'main':
        raise ValueError('originals_require_scheduled_main')
    runs = fetch(f'repos/{repo}/actions/workflows/sync.yml/runs?event=schedule&branch=main&per_page=100')['workflow_runs']
    earlier = [r for r in runs if int(r['id']) < int(current)]
    if not earlier:
        # The run listing must reach beyond the activation boundary to prove an initial run.
        if len(runs) >= 100:
            raise ValueError('run_history_incomplete')
        previous = None
    else:
        previous = max(earlier, key=lambda r: int(r['id']))
    state = None
    before_activation = previous is None or timestamp(previous['created_at']) < timestamp(enabled)
    if previous is not None:
        if previous['status'] != 'completed':
            raise ValueError('previous_schedule_not_completed')
        artifacts = fetch(f"repos/{repo}/actions/runs/{previous['id']}/artifacts?per_page=100")
        matches = [a for a in artifacts['artifacts'] if a['name'] == f"substack-sync-receipt-{previous['id']}"]
        if len(matches) > 1:
            raise ValueError('ambiguous_previous_receipt')
        if matches:
            artifact = matches[0]
            if artifact['expired']:
                raise ValueError('previous_receipt_expired')
            raw = download(artifact) if download else download_artifact(repo, artifact)
            if artifact.get('digest') != 'sha256:' + hashlib.sha256(raw).hexdigest():
                raise ValueError('receipt_digest_mismatch')
            with zipfile.ZipFile(io.BytesIO(raw)) as archive:
                name = route.state_path.name
                count = archive.namelist().count(name)
                if count > 1 or (count and archive.getinfo(name).file_size > 20 * 1024 * 1024):
                    raise ValueError('previous_state_invalid')
                if count:
                    state = json.loads(archive.read(name))
        if state is not None and not state_matches(state, enabled, route):
            raise ValueError('previous_state_binding_mismatch')
    if state is None:
        if not before_activation:
            raise ValueError('previous_state_unavailable')
        state = {'schema': 'originals_state.v1', 'enabled_from': enabled, 'target': TARGET_DB, 'documents': {}}
        if route.weekly_only:
            state['route'] = route.activation_variable
    save_state(state, route)
    return state


def download_artifact(repo, artifact):
    response = requests.get(f"https://api.github.com/repos/{repo}/actions/artifacts/{artifact['id']}/zip",
                            headers={'Authorization': 'Bearer ' + os.environ['GH_TOKEN']},
                            timeout=30, allow_redirects=False)
    if response.status_code != 302:
        raise ValueError('artifact_download_redirect_missing')
    location = response.headers.get('Location', '')
    if urlsplit(location).scheme != 'https':
        raise ValueError('artifact_download_url_invalid')
    # Never forward the GitHub credential to the signed storage URL.
    response = requests.get(location, timeout=60, allow_redirects=False)
    if response.status_code != 200 or len(response.content) > 20 * 1024 * 1024:
        raise ValueError('artifact_download_failed')
    return response.content


if __name__ == '__main__':
    restore(route=active_route())
