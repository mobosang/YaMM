"""Create a source-only deployment ZIP. Never includes runtime data or credentials."""
from pathlib import Path
from subprocess import check_output
from zipfile import ZipFile, ZIP_DEFLATED

root = Path(__file__).resolve().parents[1]
out = root / 'dist' / 'sbtg2cloud-source.zip'
out.parent.mkdir(exist_ok=True)
files = [root / name for name in ('Dockerfile', 'compose.yaml', 'compose.om.yaml', 'compose.om-server.yaml', 'requirements.txt', 'README.md', 'CHANGELOG.md',
                                  '.env.example', '.dockerignore', '.gitignore')]
# Keep local scripts, data and credentials out of the distribution. The built
# UI may have new content hashes before staging; include only referenced assets.
tracked = check_output(['git', 'ls-files', '-z', '--', 'app', 'docs', 'tests', 'scripts',
                        'dataplane', 'tools/onemedia'], cwd=root).decode().split('\0')
for name in tracked:
    if name and not name.startswith('app/static/assets/') and (root / name).is_file():
        files.append(root / name)
index = (root / 'app/static/index.html').read_text(encoding='utf-8')
files.extend(p for p in (root / 'app/static/assets').iterdir() if f'/static/assets/{p.name}"' in index)
with ZipFile(out, 'w', ZIP_DEFLATED) as archive:
    for path in sorted(files):
        archive.write(path, 'sbtg2cloud/' + path.relative_to(root).as_posix())
print(out)
