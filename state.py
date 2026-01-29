from enum import Enum

class Role(Enum):
    """
        نقش‌های موجود در سیستم توزیع‌شده

        این Enum سه نقش اصلی را در یک سیستم مبتنی بر اجماع تعریف می‌کند:

        Attributes
        ----------
        FOLLOWER : str
            نقش دنبال‌کننده. نودهایی که دستورات رهبر را دنبال می‌کنند.
        CANDIDATE : str
            نقش کاندیدا. نودهایی که در حال شرکت در انتخابات رهبری هستند.
        LEADER : str
            نقش رهبر. نودی که مسئولیت هدایت و هماهنگی سیستم را بر عهده دارد.

        Examples
        --------
        >>> current_role = Role.FOLLOWER
        >>> current_role.value
        'Follower'
        >>> current_role.name
        'FOLLOWER'

        Notes
        -----
        - نقش‌ها می‌توانند در طول زمان تغییر کنند
        - فقط یک نود می‌تواند در هر زمان نقش LEADER داشته باشد
        """

    FOLLOWER = "Follower"
    CANDIDATE = "Candidate"
    LEADER = "Leader"
