import random
from typing import final

# ثابت‌های الگوریتم Raft
ELECTION_TIMEOUT_MIN: final = 1500  # حداقل زمان‌انتظار انتخابات بر حسب میلی‌ثانیه
ELECTION_TIMEOUT_MAX: final = 3000  # حداکثر زمان‌انتظار انتخابات بر حسب میلی‌ثانیه
HEARTBEAT_INTERVAL: final = 500     # فاصله ارسال ضربان قلب بر حسب میلی‌ثانیه


def random_election_timeout() -> int:
    """ایجاد زمان انتخابات تصادفی برای جلوگیری از split vote.

    در Raft هر گره timeout تصادفی مستقل دارد.

    Returns:
        زمان تصادفی بین ELECTION_TIMEOUT_MIN و MAX (میلی‌ثانیه)
    """
    return random.randint(ELECTION_TIMEOUT_MIN, ELECTION_TIMEOUT_MAX)