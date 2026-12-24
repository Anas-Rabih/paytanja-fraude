import pytest

from streaming.session import creer_session


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    session = creer_session("tests", tmp_path_factory.mktemp("lakehouse"))
    yield session
    session.stop()
