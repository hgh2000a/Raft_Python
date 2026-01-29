import threading
import time
from config import random_election_timeout, HEARTBEAT_INTERVAL

import threading


class RepeatedTimer:
    """یک تایمر تکراری که یک تابع را در فواصل زمانی ثابت اجرا می‌کند.

    این کلاس یک تایمر تکراری را با استفاده از یک thread پس‌زمینه پیاده‌سازی می‌کند.
    این کلاس به خصوص برای پیاده‌سازی مکانیزم‌های heartbeat در سیستم‌های توزیع‌شده
    مانند الگوریتم اجماع Raft مفید است.

    Attributes
    ----------
    interval : float
        فاصله زمانی بین اجراهای تابع بر حسب ثانیه.
    function : callable
        تابعی که به صورت دوره‌ای اجرا می‌شود.
    thread : threading.Thread or None
        thread پس‌زمینه که تایمر را اجرا می‌کند، یا None اگر شروع نشده باشد.
    stop_event : threading.Event
        رویداد (Event) برای سیگنال‌دهی به thread تایمر برای توقف.

    Methods
    -------
    start()
        تایمر تکراری را شروع می‌کند.
    stop()
        تایمر تکراری را متوقف می‌کند.
    _run()
        متد داخلی که در thread تایمر اجرا می‌شود.

    Examples
    --------
    >>> def heartbeat():
    ...     print("ارسال heartbeat")
    ...
    >>> # ایجاد یک تایمر که هر 500ms تابع heartbeat را اجرا می‌کند
    >>> timer = RepeatedTimer(500, heartbeat)
    >>> timer.start()  # شروع اجرای دوره‌ای
    >>> # ... انجام کارهای دیگر ...
    >>> timer.stop()   # توقف تایمر زمانی که کار تمام شد
    """

    def __init__(self, interval, function):
        self.interval = interval / 1000.0
        self.function = function
        self.thread = None
        self.stop_event = threading.Event()

    def _run(self):
        while not self.stop_event.wait(self.interval):
            self.function()

    def start(self):
        if self.thread is None:
            self.thread = threading.Thread(target=self._run, daemon=True)
            self.thread.start()

    def stop(self):
        if self.stop_event:
            self.stop_event.set()


class ElectionTimer:
    """تایمر انتخابات برای الگوریتم اجماع Raft.

        این کلاس یک تایمر تک‌باره پیاده‌سازی می‌کند که پس از یک زمان تصادفی
        منقضی می‌شود و یک تابع callback را فراخوانی می‌کند. این تایمر
        برای مدیریت زمان‌انتظار انتخابات (election timeout) در گره‌های
        فالوور الگوریتم Raft استفاده می‌شود.

        Attributes
        ----------
        timeout_callback : callable
            تابعی که پس از منقضی شدن تایمر فراخوانی می‌شود.
        thread : threading.Thread or None
            thread پس‌زمینه که تایمر را اجرا می‌کند، یا None.
        stop_event : threading.Event
            رویداد برای سیگنال‌دهی توقف به thread تایمر.

        Methods
        -------
        start()
            تایمر را با زمان تصادفی شروع می‌کند.
        stop()
            تایمر را متوقف می‌کند.
        reset()
            تایمر را متوقف و دوباره شروع می‌کند (ریست).

        Examples
        --------
        >>> def on_election_timeout():
        ...     print("زمان انتخابات به پایان رسید - شروع انتخابات جدید")
        ...
        >>> timer = ElectionTimer(on_election_timeout)
        >>> timer.start()  # شروع تایمر با زمان تصادفی
        >>> # اگر heartbeat دریافت شود:
        >>> timer.reset()  # ریست تایمر
        >>> # اگر گره تبدیل به رهبر شود:
        >>> timer.stop()   # توقف تایمر
        """
    def __init__(self, timeout_callback):
        self.timeout_callback = timeout_callback
        self.thread = None
        self.stop_event = threading.Event()

    def start(self):
        self.stop_event.clear()
        timeout = random_election_timeout() / 1000.0

        def run():
            if not self.stop_event.wait(timeout):
                self.timeout_callback()

        self.thread = threading.Thread(target=run, daemon=True)
        self.thread.start()

    def reset(self):
        self.stop()
        self.start()

    def stop(self):
        self.stop_event.set()