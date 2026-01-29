class RequestVote:
    """پیام درخواست رأی (RequestVote RPC) در الگوریتم Raft.

    هنگامی که یک گره به حالت کاندیدا (Candidate) تغییر می‌کند، این پیام را
    به تمام گره‌های دیگر ارسال می‌کند تا برای رهبری درخواست رأی کند.

    Parameters
    ----------
    term : int
        شماره دوره (term) کاندیدا. نشان‌دهنده آخرین termی است که کاندیدا دیده است.
    candidate_id : int
        شناسه یکتای گره کاندیدا که درخواست رأی می‌دهد.
    last_log_index : int
        اندیس (index) آخرین ورودی در لاگ کاندیدا.
    last_log_term : int
        شماره دوره (term) آخرین ورودی در لاگ کاندیدا.

    Attributes
    ----------
    term : int
        شماره دوره درخواست رأی.
    candidate_id : int
        شناسه گره ارسال‌کننده درخواست.
    last_log_index : int
        آخرین اندیس لاگ کاندیدا.
    last_log_term : int
        دوره آخرین ورودی لاگ کاندیدا.

    Examples
    --------
    >>> # یک گره کاندیدا با شناسه ۳ و term 5
    >>> # لاگ آن تا اندیس ۱۰ با آخرین term برابر ۴
    >>> request = RequestVote(
    ...     term=5,
    ...     candidate_id=3,
    ...     last_log_index=10,
    ...     last_log_term=4
    ... )
    >>> request.candidate_id
    3
    >>> request.last_log_index
    10

    """

    def __init__(self, term, candidate_id, last_log_index, last_log_term):
        self.term = term
        self.candidate_id = candidate_id
        self.last_log_index = last_log_index
        self.last_log_term = last_log_term


class RequestVoteResponse:
    """پاسخ به درخواست رأی (RequestVote Response) در الگوریتم Raft.

    این پیام پاسخ یک گره (فالوور) به درخواست رأی از یک کاندیدا است.

    Parameters
    ----------
    term : int
        شماره دوره فعلی گره پاسخ‌دهنده. اگر term کاندیدا قدیمی‌تر باشد،
        این مقدار برای آگاه‌سازی کاندیدا ارسال می‌شود.
    vote_granted : bool
        آیا رأی داده شده است یا خیر.

    Attributes
    ----------
    term : int
        شماره دوره گره پاسخ‌دهنده.
    vote_granted : bool
        وضعیت اعطای رأی (True = رأی داده شده، False = رأی داده نشده).

    Examples
    --------
    >>> # پاسخ مثبت به درخواست رأی
    >>> positive_response = RequestVoteResponse(term=5, vote_granted=True)
    >>> positive_response.vote_granted
    True

    >>> # پاسخ منفی به دلیل term قدیمی
    >>> negative_response = RequestVoteResponse(term=6, vote_granted=False)
    >>> negative_response.vote_granted
    False
    >>> negative_response.term  # کاندیدا باید term خود را به روز کند
    6
    """

    def __init__(self, term, vote_granted: bool):
        self.term = term
        self.vote_granted = vote_granted



class AppendEntries:
    """پیام AppendEntries RPC در الگوریتم Raft.

    این پیام دو هدف اصلی دارد:
    ۱. به عنوان heartbeat برای نشان دادن زنده بودن رهبر
    ۲. برای replicate کردن لاگ انتری‌ها روی فالوورها

    Parameters
    ----------
    term : int
        شماره دوره رهبر (leader's term).
    leader_id : int
        شناسه یکتای گره رهبر.
    prev_log_index : int
        اندیس لاگ انتری بلافاصله قبل از entries جدید.
    prev_log_term : int
        شماره دوره لاگ انتری بلافاصله قبل از entries جدید.
    entries : list[LogEntry]
        لیست لاگ انتری‌های جدید برای افزودن به لاگ (ممکن است خالی باشد).
    leader_commit : int
        آخرین اندیس commit شده توسط رهبر (leader's commit index).

    Attributes
    ----------
    term : int
        شماره دوره رهبر.
    leader_id : int
        شناسه گره رهبر.
    prev_log_index : int
        اندیس entry قبلی در لاگ.
    prev_log_term : int
        شماره دوره entry قبلی در لاگ.
    entries : list[LogEntry]
        entries جدید برای اضافه شدن به لاگ.
    leader_commit : int
        آخرین اندیس commit شده.

    Examples
    --------
    >>> # Heartbeat خالی (بدون entries جدید)
    >>> heartbeat = AppendEntries(
    ...     term=5,
    ...     leader_id=1,
    ...     prev_log_index=10,
    ...     prev_log_term=4,
    ...     entries=[],  # لیست خالی برای heartbeat
    ...     leader_commit=8
    ... )

    >>> # با entries جدید برای replication
    >>> new_entries = [
    ...     LogEntry(term=5, command="SET x 10"),
    ...     LogEntry(term=5, command="INCR x")
    ... ]
    >>> append_request = AppendEntries(
    ...     term=5,
    ...     leader_id=1,
    ...     prev_log_index=10,
    ...     prev_log_term=4,
    ...     entries=new_entries,
    ...     leader_commit=10
    ... )

    Notes
    -----
    - اگر entries خالی باشد، این پیام به عنوان heartbeat عمل می‌کند.
    - prev_log_index و prev_log_term برای consistency check استفاده می‌شوند:
      فالوور بررسی می‌کند که آیا در اندیس prev_log_index خود entryای با
      term برابر prev_log_term دارد یا خیر.
    - اگر consistency check موفق باشد، فالوور entries جدید را اضافه می‌کند.
    - leader_commit برای به‌روزرسانی commit_index فالوورها استفاده می‌شود.
    - رهبر باید به طور منظم (معمولاً هر HEARTBEAT_INTERVAL) این پیام را
      حتی اگر entries جدیدی نداشته باشد، ارسال کند.

    See Also
    --------
    AppendEntriesResponse : پاسخ به پیام AppendEntries
    LogEntry : ساختار هر entry در لاگ
    RepeatedTimer : تایمر برای ارسال دوره‌ای heartbeat
    """
    def __init__(self, term, leader_id, prev_log_index, prev_log_term, entries, leader_commit):
        self.term = term
        self.leader_id = leader_id
        self.prev_log_index = prev_log_index
        self.prev_log_term = prev_log_term
        self.entries = entries  # لیست LogEntry
        self.leader_commit = leader_commit


class AppendEntriesResponse:
    """پاسخ به پیام AppendEntries RPC در الگوریتم Raft.

        این پیام پاسخ یک فالوور به درخواست AppendEntries از رهبر است.

        Parameters
        ----------
        term : int
            شماره دوره فعلی فالوور. اگر term رهبر قدیمی‌تر باشد،
            این مقدار برای آگاه‌سازی رهبر ارسال می‌شود.
        success : bool
            آیا عملیات AppendEntries موفق بوده است یا خیر.
        match_index : int
            آخرین اندیسی که روی این فالوور با موفقیت replicate شده است.

        Attributes
        ----------
        term : int
            شماره دوره گره پاسخ‌دهنده.
        success : bool
            وضعیت موفقیت عملیات (True = موفق، False = ناموفق).
        match_index : int
            اندیس آخرین entry تطبیق‌یافته.

        Examples
        --------
        >>> # پاسخ موفقیت‌آمیز
        >>> success_response = AppendEntriesResponse(
        ...     term=5,
        ...     success=True,
        ...     match_index=12  # آخرین entry با موفقیت replicate شده
        ... )

        >>> # پاسخ ناموفق به دلیل inconsistency در لاگ
        >>> failure_response = AppendEntriesResponse(
        ...     term=5,
        ...     success=False,
        ...     match_index=8  # آخرین نقطه‌ای که لاگ‌ها match می‌کنند
        ... )

        >>> # پاسخ ناموفق به دلیل term قدیمی رهبر
        >>> stale_term_response = AppendEntriesResponse(
        ...     term=7,  # فالوور در term جدیدتری است
        ...     success=False,
        ...     match_index=-1
        ... )

        Notes
        -----
        - اگر success=False و term پاسخ > term درخواست باشد:
          رهبر باید بلافاصله به فالوور تبدیل شود.
        - اگر success=False به دلیل inconsistency در لاگ باشد:
          رهبر باید prev_log_index را کاهش دهد و دوباره امتحان کند.
        - match_index به رهبر کمک می‌کند تا commit_index را به‌روز کند:
          رهبر match_indexهای همه فالوورها را بررسی می‌کند و اگر
          اکثریت در یک اندیس match کردند، می‌تواند آن را commit کند.
        - اگر entries خالی بوده (heartbeat)، معمولاً success=True است.

        See Also
        --------
        AppendEntries : درخواست AppendEntries اولیه
        Node.handle_append_entries : پردازش AppendEntries در گره مقصد
        Node.send_append_entries : ارسال AppendEntries توسط رهبر
        """
    def __init__(self, term, success: bool, match_index: int):
        self.term = term
        self.success = success
        self.match_index = match_index
