import random
import string


def generate_random_string(length: int = 4, alphanum: bool = False) -> str:
    chars = string.ascii_letters + string.digits
    if not alphanum:
        chars += r'!@#$%^&*()-=_+[]{};\':",./<>?'
    return ''.join(random.choice(chars) for _ in range(length))
