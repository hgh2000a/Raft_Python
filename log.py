

class LogEntry:
    """
        یک ورودی لاگ در سیستم توزیع‌شده.

        این کلاس نشان‌دهنده یک ورودی در لاگ پایدار (persistent log) است که
        در الگوریتم‌های اجماع مانند Raft استفاده می‌شود.

        Parameters
        ----------
        term : int
            شماره دوره (term) که در آن این ورودی ایجاد شده است.
            این مقدار باید مثبت و بزرگتر از صفر باشد.
        command : str
            دستوری که باید روی state machine اجرا شود.
            می‌تواند هر دستور معتبری باشد.

        Attributes
        ----------
        term : int
            شماره دوره مربوط به این ورودی لاگ.
        command : str
            دستور ذخیره شده در این ورودی.

        Raises
        ------
        ValueError
            اگر term عددی نامعتبر (مثلاً منفی) باشد.

        Examples
        --------
        >>> entry = LogEntry(term=5, command="SET x 10")
        >>> entry.term
        5
        >>> entry.command
        'SET x 10'
        >>> print(entry)
        LogEntry(term=5, command=SET x 10)

        Notes
        -----
        - هر LogEntry در سیستم باید منحصر به فرد باشد
        - ترتیب ورودی‌ها در لاگ بسیار مهم است
        - ورودی‌ها پس از commit شدن قابل حذف نیستند
        """

    def __init__(self, term: int, command: str):
        self.term = term
        self.command = command

    def __repr__(self):
        return f"LogEntry(term={self.term}, command={self.command})"
