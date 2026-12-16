import random
import requests
import sentry_sdk
import string

from sentry_sdk.integrations.loguru import LoggingLevels, LoguruIntegration

from config import settings


def init_sentry(service: str) -> None:
    if not settings.SENTRY_DSN:
        return
    sentry_sdk.init(
        dsn=settings.SENTRY_DSN,
        environment=settings.SENTRY_ENVIRONMENT,
        release=settings.SENTRY_RELEASE or None,
        traces_sample_rate=1.0 if settings.SENTRY_ENVIRONMENT != 'production' else 0.1,
        integrations=[
            LoguruIntegration(
                level=LoggingLevels.INFO.value,
                breadcrumb_level=LoggingLevels.INFO.value,
                event_level=LoggingLevels.ERROR.value,
            ),
        ],
    )
    sentry_sdk.set_tag('service', service)


def send_message(message: str):
    if settings.DISCORD_WEBHOOK_URL is not None:
        requests.post(settings.DISCORD_WEBHOOK_URL, json={'content': message})


def generate_random_string(length: int = 4, alphanum: bool = False): return ''.join(random.choice(string.ascii_letters + string.digits + (r'!@#$%^&*()-=_+[]{};\':",./<>?' if not alphanum else '')) for _ in range(length))
