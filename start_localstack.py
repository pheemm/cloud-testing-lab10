import subprocess
import time
from pathlib import Path
import requests

ROOT = Path(__file__).resolve().parent


def start_localstack():
    try:
        subprocess.run(['docker', 'compose', 'up', '-d'], cwd=ROOT, check=True)
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            try:
                response = requests.get('http://localhost:4566/_localstack/health', timeout=2)
                services = response.json().get('services', {})
                if response.ok and all(services.get(s) in ('available', 'running') for s in ('s3', 'sqs')):
                    print('LocalStack готов')
                    return True
            except (requests.RequestException, ValueError):
                pass
            time.sleep(2)
    except (OSError, subprocess.CalledProcessError) as error:
        print(f'Ошибка запуска Docker: {error}')
    return False


def stop_localstack():
    subprocess.run(['docker', 'compose', 'down'], cwd=ROOT, check=True)


if __name__ == '__main__':
    raise SystemExit(0 if start_localstack() else 1)
