from pathlib import Path
root=Path(__file__).resolve().parents[1]
text=(root/'compose.yaml').read_text()
for item in ('rabbit1:', 'rabbit2:', 'rabbit3:', 'yb1:', 'yb2:', 'yb3:', 'api:', 'worker:', 'redis:'):
    assert item in text, item
for item in ('app/api.py','app/worker.py','scripts/generate.py','CONTRIBUTIONS.md','THIRD_PARTY.md'):
    assert (root/item).exists(), item
print('PASS: expected repository services and submission declarations exist')
