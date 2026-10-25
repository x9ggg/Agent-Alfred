"""Temporary V13 evidence check: source, public HTTP inventory and built wheel."""
import hashlib
import json
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import urlopen
from zipfile import ZipFile

from agent_alfred.gateway.web.assets import ASSETS, page_asset

root = Path('src/agent_alfred/ops/static')
output = Path('.scratch/v13')
expected = {name for name, _ in ASSETS.values()} | {'index.html'}
non_resource = {'.gitkeep'}
assert (root / '.gitkeep').read_bytes() == b''
source = {p.name for p in root.iterdir() if p.is_file()}
wheel = next((output / 'dist').glob('*.whl'))
with ZipFile(wheel) as archive:
    packaged = {p.rsplit('/', 1)[-1] for p in archive.namelist()
                if p.startswith('agent_alfred/ops/static/')}
    rows = []
    for url, name in [(url, data[0]) for url, data in ASSETS.items()] + [('/', 'index.html')]:
        data, content_type = page_asset(url)
        with urlopen('http://127.0.0.1:18363' + url) as response:
            served = response.read()
            actual_type = response.headers.get('Content-Type')
            status = response.status
        rows.append({'url': url, 'file': name, 'http_status': status,
                     'content_type_equal': actual_type == content_type,
                     'source_service_wheel_equal': data == served == archive.read('agent_alfred/ops/static/' + name),
                     'sha256': hashlib.sha256(data).hexdigest()})
try:
    urlopen('http://127.0.0.1:18363/assets/.gitkeep')
    raise AssertionError('Non-resource placeholder was served')
except HTTPError as error:
    assert error.code == 404
result = {'public_inventory': sorted(expected), 'source_files': sorted(source),
          'wheel_files': sorted(packaged), 'non_resource_files': sorted(non_resource),
          'non_resource_http_status': 404,
          'inventory_equal': expected == source - non_resource == packaged - non_resource,
          'assets': rows, 'wheel_sha256': hashlib.sha256(wheel.read_bytes()).hexdigest()}
(output / 'assets-manifest.json').write_text(json.dumps(result, indent=2) + '\n')
assert result['inventory_equal']
assert all(r['source_service_wheel_equal'] and r['content_type_equal'] and r['http_status'] == 200 for r in rows)
print(f'PASS: {len(rows)} public resources match source, HTTP and wheel; .gitkeep is empty and not served.')
