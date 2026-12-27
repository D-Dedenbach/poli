import time
from functools import wraps
from collections import deque

def rate_limit(max_per_second: int):
    """
    Decorator to limit how many times a function can be called per second.0
    Limit applied is a sliding window rate limit for the past second to not exceed max calls per sec
    """

    # Using deque (double-ended queue) for easier removal/appending to front of queue
    call_times = deque()

    def decorator(func):

        @wraps(func)
        def wrapper(*args, **kwargs):
            now = time.time()

            # Remove timestamps fallen out of 1-second window
            # Oldest timestamps are always to the left, as we append right with new ones
            while call_times and now-call_times[0] >= 1.0:
                call_times.popleft()
                
            if len(call_times) >= max_per_second:
                ready_at = call_times[0] + 1.0
                wait_time = ready_at - now
                if wait_time > 0:
                    time.sleep(wait_time)

                    now = time.time()
                    while call_times and now - call_times[0] >= 1.0:
                        call_times.popleft()

            call_times.append(now)
            return func(*args, **kwargs)
        return wrapper
    return decorator
            


