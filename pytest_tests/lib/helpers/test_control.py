import logging
from functools import wraps
from time import sleep, time

from _pytest.outcomes import Failed
from helpers.utility import parse_version
from neofs_testlib.env.env import NeoFSEnv
from pytest import fail, skip

logger = logging.getLogger("NeoLogger")


class expect_not_raises:
    """
    Decorator/Context manager check that some action, method or test does not raises exceptions

    Useful to set proper state of failed test cases in allure

    Example:
        def do_stuff():
            raise Exception("Fail")

        def test_yellow(): <- this test is marked yellow (Test Defect) in allure
            do_stuff()

        def test_red(): <- this test is marked red (Failed) in allure
            with expect_not_raises():
                do_stuff()

        @expect_not_raises()
        def test_also_red(): <- this test is also marked red (Failed) in allure
            do_stuff()
    """

    def __enter__(self):
        pass

    def __exit__(self, exception_type, exception_value, exception_traceback):
        if exception_value:
            fail(str(exception_value))

    def __call__(self, func):
        @wraps(func)
        def impl(*a, **kw):
            with expect_not_raises():
                func(*a, **kw)

        return impl


def wait_for_success(max_wait_time: int = 60, interval: float = 1):
    """
    Decorator to wait for some conditions/functions to pass successfully.
    This is useful if you don't know exact time when something should pass successfully and do not
    want to use sleep(X) with too big X.

    Be careful though, wrapped function should only check the state of something, not change it.
    """

    def wrapper(func):
        @wraps(func)
        def impl(*a, **kw):
            start = int(round(time()))
            last_exception = None
            while start + max_wait_time >= int(round(time())):
                try:
                    return func(*a, **kw)
                except Exception as ex:
                    logger.debug(ex)
                    last_exception = ex
                    sleep(interval)
                except Failed as ex:
                    logger.debug(ex)
                    last_exception = ex
                    sleep(interval)

            # timeout exceeded with no success, raise last_exception
            raise last_exception

        return impl

    return wrapper


def skip_without_tombstone_lifetime(neofs_env: NeoFSEnv) -> None:
    """Skip tests when neofs-node is v0.59.0 or older (0.59.0-N-g<sha> master builds run)."""
    node_version = neofs_env.get_binary_version(neofs_env.neofs_node_path)
    if parse_version(node_version) <= parse_version("0.59.0"):
        skip(f"global tombstone lifetime requires neofs-node newer than v0.59.0, got {node_version}")
