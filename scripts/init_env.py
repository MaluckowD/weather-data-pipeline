import base64
import os
from pathlib import Path
import secrets


def main():
    path = Path(__file__).resolve().parents[1] / '.env'
    content = path.read_text(encoding='utf-8') if path.exists() else ''
    for line in content.splitlines():
        if line.strip().startswith('AIRFLOW_FERNET_KEY='):
            if not line.split('=', 1)[1].strip():
                raise SystemExit('AIRFLOW_FERNET_KEY is empty; restore the existing key.')
            print('Existing Airflow key retained.')
            return
    key = base64.urlsafe_b64encode(secrets.token_bytes(32)).decode('ascii')
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600),
                   'w', encoding='utf-8') as output:
        output.write(('\n' if content and not content.endswith('\n') else '')
                     + 'AIRFLOW_FERNET_KEY=' + key + '\n')
    print('Shared Airflow key saved in .env.')


if __name__ == '__main__':
    main()
